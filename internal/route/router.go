// Package route 负责「接收」与「分发」之间的那道队列。
//
// 结构不可省：没有队列就只能是「收到即转发」，下游慢 2 秒，
// 发送方的 POST 就挂 2 秒——旁路的故障被重新拉回上游。
package route

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/health"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
)

// ErrSkip 表示这一批对该下游无事可做（例如全是与本路无关的 span）。
// 既不算成功也不算失败，避免把「跳过」记成下游健康信号。
var ErrSkip = errors.New("skipped")

// Job 是一批待导出的原始负载。
//
// Body 保持原始字节：重新序列化会丢未知字段，JSON 输入还会退化。
type Job struct {
	Body        []byte
	ContentType string
	ReceivedAt  time.Time
}

// Exporter 是一路下游。
type Exporter interface {
	Name() string
	Export(ctx context.Context, j Job) error
}

// Router 持有队列与 worker。
type Router struct {
	queue     chan Job
	stop      chan struct{}
	exporters []Exporter
	tracker   *health.Tracker
	counters  *metrics.Counters
	timeout   time.Duration
	grace     time.Duration
	log       *slog.Logger

	wg      sync.WaitGroup
	closing atomic.Bool

	failMu      sync.Mutex
	failPending int64
	lastFailLog time.Time

	statMu sync.Mutex
	stats  map[string]*ExporterStat
}

// ExporterStat 是单路下游的累计结果，面板按名字展示。
type ExporterStat struct {
	Name   string `json:"name"`
	OK     int64  `json:"ok"`
	Failed int64  `json:"failed"`
}

// New 构造 Router。timeout 是单次导出超时，grace 是关闭时的冲刷上限。
func New(
	queueSize, workers int,
	exporters []Exporter,
	tracker *health.Tracker,
	counters *metrics.Counters,
	timeout, grace time.Duration,
	log *slog.Logger,
) *Router {
	r := &Router{
		queue:     make(chan Job, queueSize),
		stop:      make(chan struct{}),
		exporters: exporters,
		tracker:   tracker,
		counters:  counters,
		timeout:   timeout,
		grace:     grace,
		log:       log,
		stats:     make(map[string]*ExporterStat, len(exporters)),
	}
	for _, e := range exporters {
		r.stats[e.Name()] = &ExporterStat{Name: e.Name()}
	}
	for i := 0; i < workers; i++ {
		r.wg.Add(1)
		go r.worker(i)
	}
	return r
}

// Enqueue 非阻塞入队。队满直接丢弃并计数，绝不等待。
//
// 这是全项目的核心契约：调用方是 new-api 的请求协程，
// 在这里多等一毫秒，就是网关 p99 多一毫秒。
//
// 注意 select 里的 default：少了它，队满瞬间调用方就被挂住。
func (r *Router) Enqueue(j Job) bool {
	if r.closing.Load() {
		r.counters.Dropped.Add(1)
		return false
	}
	select {
	case r.queue <- j:
		r.counters.QueueDepth.Store(int64(len(r.queue)))
		return true
	default:
		r.counters.Dropped.Add(1)
		return false
	}
}

// Depth 返回当前队列深度。
func (r *Router) Depth() int { return len(r.queue) }

func (r *Router) worker(id int) {
	defer r.wg.Done()
	for {
		select {
		case j := <-r.queue:
			r.counters.QueueDepth.Store(int64(len(r.queue)))
			r.dispatch(j)
		case <-r.stop:
			return
		}
	}
}

func (r *Router) dispatch(j Job) {
	for _, e := range r.exporters {
		ctx, cancel := context.WithTimeout(context.Background(), r.timeout)
		err := e.Export(ctx, j)
		cancel()
		if errors.Is(err, ErrSkip) {
			continue
		}
		if err != nil {
			r.counters.ForwardedFailed.Add(1)
			r.bumpStat(e.Name(), false)
			r.tracker.Failure()
			r.logFailure(e.Name(), err)
			continue
		}
		r.counters.ForwardedOK.Add(1)
		r.bumpStat(e.Name(), true)
		r.tracker.Success()
	}
}

func (r *Router) bumpStat(name string, ok bool) {
	r.statMu.Lock()
	defer r.statMu.Unlock()
	st := r.stats[name]
	if st == nil {
		st = &ExporterStat{Name: name}
		r.stats[name] = st
	}
	if ok {
		st.OK++
	} else {
		st.Failed++
	}
}

// ExporterStats 返回各路的累计结果，顺序按名字稳定排序。
func (r *Router) ExporterStats() []ExporterStat {
	r.statMu.Lock()
	defer r.statMu.Unlock()
	out := make([]ExporterStat, 0, len(r.stats))
	for _, st := range r.stats {
		out = append(out, *st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// logFailure 做限速：每 30 秒最多一条，带累计值。
// 关机时段每秒几百条日志会把磁盘写满，而这类日志没有信息增量。
func (r *Router) logFailure(name string, err error) {
	r.failMu.Lock()
	r.failPending++
	now := time.Now()
	if now.Sub(r.lastFailLog) < 30*time.Second {
		r.failMu.Unlock()
		return
	}
	pending := r.failPending
	r.failPending = 0
	r.lastFailLog = now
	r.failMu.Unlock()

	r.log.Warn("导出失败（限速日志）", "exporter", name, "err", err, "pending", pending)
}

// Shutdown 停止接收，冲刷在途批次，最多等 grace。
func (r *Router) Shutdown() {
	r.closing.Store(true)
	deadline := time.Now().Add(r.grace)

	// 等队列排空（worker 会持续消费）。超时则直接停。
	for len(r.queue) > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	left := len(r.queue)

	close(r.stop)
	r.wg.Wait()

	if left > 0 {
		r.counters.Dropped.Add(int64(left))
		r.log.Warn("冲刷超时，丢弃剩余批次", "remaining", left)
	} else {
		r.log.Info("队列已冲刷完毕")
	}
}
