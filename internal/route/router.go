// Package route 负责「接收」与「分发」之间的那几道队列。
//
// 017 之前只有一条队列，所有下游共享：任何一路慢，整条队列跟着堵。
// 现在每条下游一条独立泳道（lane），各有自己的队列、并发和积压；
// 队满不再直接丢，而是写进 spool 由后台补投。
package route

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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

// Job 是一批待分发的原始负载。
//
// Body 保持原始字节：重新序列化会丢未知字段，JSON 输入还会退化。
// 队列里只传 *Job，多路共享同一份字节，全部消费完才回收。
type Job struct {
	ID          string
	Kind        string
	Source      string
	Path        string
	ContentType string
	Body        []byte
	ReceivedAt  time.Time
	Meta        map[string]string
}

// Exporter 是一路下游。
type Exporter interface {
	Name() string
	Export(ctx context.Context, j *Job) error
}

// lane 是一条下游泳道。队列、并发、健康状态、spool 全在这条线上闭环。
type lane struct {
	name     string
	exporter Exporter
	q        chan *Job
	stop     chan struct{}
	wg       sync.WaitGroup

	tracker *health.Tracker
	dropped atomic.Int64

	spool   *spoolQueue
	timeout time.Duration

	statMu sync.Mutex
	stat   ExporterStat
}

// ExporterStat 是单路下游的累计结果，面板按名字展示。
type ExporterStat struct {
	Name    string         `json:"name"`
	OK      int64          `json:"ok"`
	Failed  int64          `json:"failed"`
	Dropped int64          `json:"dropped"`
	Depth   int            `json:"depth"`
	Detail  map[string]any `json:"detail,omitempty"`
}

// detailer 是可选接口：导出器可额外暴露本路统计（排除计数、生效地址等）。
type detailer interface{ Detail() map[string]any }

// Router 持有多条泳道。
type Router struct {
	lanes    []*lane
	counters *metrics.Counters
	timeout  time.Duration
	grace    time.Duration
	log      *slog.Logger

	wg      sync.WaitGroup
	closing atomic.Bool

	failMu      sync.Mutex
	failPending int64
	lastFailLog time.Time
}

// Options 是 Router 的构造参数。
type Options struct {
	QueueSize   int
	Workers     func(lane string) int
	Timeout     time.Duration
	Timeouts    func(lane string) time.Duration
	Grace       time.Duration
	SpoolOnFull bool
	SpoolDir    string
	SpoolMax    int64
	SpoolTTL    time.Duration
	Log         *slog.Logger
}

// New 构造 Router 并按泳道启动 worker。
func New(exporters []Exporter, counters *metrics.Counters, opt Options) *Router {
	r := &Router{
		counters: counters,
		timeout:  opt.Timeout,
		grace:    opt.Grace,
		log:      opt.Log,
	}
	for _, e := range exporters {
		l := &lane{
			name:     e.Name(),
			exporter: e,
			q:        make(chan *Job, opt.QueueSize),
			stop:     make(chan struct{}),
			tracker:  health.New(2),
			stat:     ExporterStat{Name: e.Name()},
			timeout:  opt.Timeout,
		}
		// archive 不接 spool：它挂到 spool 上会「写盘失败 → 进 spool → 补投又写盘」
		// 自喂自循环，磁盘越满越糟。spool 只做网络下游的兜底。
		if opt.SpoolOnFull && opt.SpoolDir != "" && e.Name() != "archive" {
			l.spool = newSpoolQueue(opt.SpoolDir, l.name, opt.SpoolMax, opt.SpoolTTL, opt.Log)
		}
		if opt.Timeouts != nil {
			if d := opt.Timeouts(e.Name()); d > 0 {
				l.timeout = d
			}
		}
		workers := 2
		if opt.Workers != nil && opt.Workers(l.name) >= 0 {
			workers = opt.Workers(l.name)
		}
		for i := 0; i < workers; i++ {
			l.wg.Add(1)
			r.wg.Add(1)
			go r.worker(l, i)
		}
		if l.spool != nil {
			l.spool.start(r, l)
		}
		r.lanes = append(r.lanes, l)
	}
	return r
}

// Enqueue 把同一份 Job 投给每条泳道，全程非阻塞。
//
// 这是全项目的核心契约：调用方是 new-api 的请求协程，
// 在这里多等一毫秒，就是网关 p99 多一毫秒。
//
// 某一路满了只影响这一路：先写 spool，写不进才丢弃并计数。
func (r *Router) Enqueue(j *Job) bool {
	if r.closing.Load() {
		r.counters.Dropped.Add(1)
		return false
	}
	if j.ID == "" {
		j.ID = NewID()
	}
	any := false
	for _, l := range r.lanes {
		select {
		case l.q <- j:
			any = true
		default:
			if l.spool != nil && l.spool.save(j) {
				// 已落盘，数据未丢，不计 dropped
			} else {
				l.dropped.Add(1)
				r.counters.Dropped.Add(1)
			}
		}
	}
	if any {
		r.counters.QueueDepth.Store(int64(r.Depth()))
	}
	return any
}

// Depth 返回所有泳道的总深度。
func (r *Router) Depth() int {
	n := 0
	for _, l := range r.lanes {
		n += len(l.q)
	}
	return n
}

// DepthByLane 返回每条泳道的当前深度，面板按名字展示。
func (r *Router) DepthByLane() map[string]int {
	out := make(map[string]int, len(r.lanes))
	for _, l := range r.lanes {
		out[l.name] = len(l.q)
	}
	return out
}

func (r *Router) worker(l *lane, id int) {
	defer l.wg.Done()
	defer r.wg.Done()
	for {
		select {
		case j := <-l.q:
			r.counters.QueueDepth.Store(int64(r.Depth()))
			r.deliver(l, j)
		case <-l.stop:
			return
		}
	}
}

func (r *Router) deliver(l *lane, j *Job) {
	ctx, cancel := context.WithTimeout(context.Background(), l.timeout)
	err := l.exporter.Export(ctx, j)
	cancel()
	if errors.Is(err, ErrSkip) {
		return
	}
	if err != nil {
		r.counters.ForwardedFailed.Add(1)
		l.bump(false)
		l.tracker.Failure()
		if l.spool != nil {
			// 下游抖动先落盘，不把失败算成终局；补投会再记结果。
			if !l.spool.save(j) {
				l.dropped.Add(1)
				r.counters.Dropped.Add(1)
			}
		}
		r.logFailure(l.name, err)
		return
	}
	r.counters.ForwardedOK.Add(1)
	l.bump(true)
	l.tracker.Success()
}

func (l *lane) bump(ok bool) {
	l.statMu.Lock()
	defer l.statMu.Unlock()
	if ok {
		l.stat.OK++
	} else {
		l.stat.Failed++
	}
}

// ExporterStats 返回各路的累计结果，顺序按名字稳定排序。
func (r *Router) ExporterStats() []ExporterStat {
	out := make([]ExporterStat, 0, len(r.lanes))
	for _, l := range r.lanes {
		l.statMu.Lock()
		st := l.stat
		l.statMu.Unlock()
		st.Dropped = l.dropped.Load()
		st.Depth = len(l.q)
		if d, ok := l.exporter.(detailer); ok {
			st.Detail = d.Detail()
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Downstreams 返回各路下游的健康状态，供 /health 与面板使用。
func (r *Router) Downstreams() map[string]health.Report {
	out := make(map[string]health.Report, len(r.lanes))
	for _, l := range r.lanes {
		out[l.name] = l.tracker.Report()
	}
	return out
}

// Tracker 返回某一路的状态机，不存在返回 nil。
func (r *Router) Tracker(name string) *health.Tracker {
	for _, l := range r.lanes {
		if l.name == name {
			return l.tracker
		}
	}
	return nil
}

// SpoolStats 返回各泳道 spool 的文件数与字节数，面板展示积压。
func (r *Router) SpoolStats() map[string]SpoolStat {
	out := make(map[string]SpoolStat, len(r.lanes))
	for _, l := range r.lanes {
		if l.spool != nil {
			out[l.name] = l.spool.stat()
		}
	}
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

// Shutdown 停止接收，逐路冲刷，最多等 grace。
func (r *Router) Shutdown() {
	r.closing.Store(true)
	deadline := time.Now().Add(r.grace)

	for r.Depth() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	left := r.Depth()

	for _, l := range r.lanes {
		close(l.stop)
	}
	r.wg.Wait()

	if left > 0 {
		r.counters.Dropped.Add(int64(left))
		r.log.Warn("冲刷超时，丢弃剩余批次", "remaining", left)
	} else {
		r.log.Info("队列已冲刷完毕")
	}
	for _, l := range r.lanes {
		if l.spool != nil {
			l.spool.stop()
		}
	}
}

// NewID 生成一个短、按时间有序、足够唯一的批次 id。
func NewID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return time.Now().UTC().Format("20060102T150405") + "-" + hex.EncodeToString(b[:])
}
