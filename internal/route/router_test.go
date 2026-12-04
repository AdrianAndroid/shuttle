package route

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/health"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
)

type slowExporter struct {
	name    string
	release chan struct{}
	calls   atomic.Int64
	fail    bool
}

func (s *slowExporter) Name() string {
	if s.name != "" {
		return s.name
	}
	return "slow"
}

func (s *slowExporter) Export(ctx context.Context, j *Job) error {
	s.calls.Add(1)
	if s.release != nil {
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.fail {
		return errors.New("boom")
	}
	return nil
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestRouter(exporters []Exporter, c *metrics.Counters, queue, workers int, opt func(*Options)) *Router {
	o := Options{
		QueueSize: queue,
		Workers:   func(string) int { return workers },
		Timeout:   time.Second,
		Grace:     2 * time.Second,
		Log:       quietLogger(),
	}
	if opt != nil {
		opt(&o)
	}
	return New(exporters, c, o)
}

// 队列满立即返回 false，绝不阻塞调用方。
func TestEnqueueNeverBlocks(t *testing.T) {
	c := &metrics.Counters{}
	release := make(chan struct{})
	exp := &slowExporter{release: release}
	r := newTestRouter([]Exporter{exp}, c, 1, 1, nil)

	// 第一条被 worker 取走后卡在导出里，第二条占满队列，第三条必须立刻被丢。
	if !r.Enqueue(&Job{Body: []byte{1}}) {
		t.Fatal("第一条应入队成功")
	}
	time.Sleep(20 * time.Millisecond)

	start := time.Now()
	for i := 0; i < 10; i++ {
		r.Enqueue(&Job{Body: []byte{1}})
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("入队阻塞了 %v，违反非阻塞契约", elapsed)
	}
	if c.Dropped.Load() == 0 {
		t.Fatal("期望出现丢弃计数")
	}
	close(release)
	r.Shutdown()
}

// 关闭时冲刷在途批次，不丢已入队的。
func TestShutdownDrainsQueue(t *testing.T) {
	c := &metrics.Counters{}
	exp := &slowExporter{}
	r := newTestRouter([]Exporter{exp}, c, 16, 2, nil)

	for i := 0; i < 10; i++ {
		r.Enqueue(&Job{Body: []byte{1}})
	}
	r.Shutdown()

	if got := exp.calls.Load(); got != 10 {
		t.Fatalf("导出次数=%d，期望 10（不应丢弃）", got)
	}
	if c.Dropped.Load() != 0 {
		t.Fatalf("dropped=%d，期望 0", c.Dropped.Load())
	}
}

// 下游失败要计入 failed 并把健康状态拉向 dead。
func TestFailureUpdatesTracker(t *testing.T) {
	c := &metrics.Counters{}
	exp := &slowExporter{fail: true}
	r := newTestRouter([]Exporter{exp}, c, 8, 1, nil)
	tr := r.Tracker(exp.Name())

	r.Enqueue(&Job{Body: []byte{1}})
	r.Enqueue(&Job{Body: []byte{1}})
	r.Shutdown()

	if c.ForwardedFailed.Load() != 2 {
		t.Fatalf("forwarded_failed=%d, want 2", c.ForwardedFailed.Load())
	}
	if tr.State() != health.Dead {
		t.Fatalf("state=%s, want dead", tr.State())
	}
}

func TestEnqueueAfterShutdownDrops(t *testing.T) {
	c := &metrics.Counters{}
	r := newTestRouter(nil, c, 4, 1, nil)
	r.Shutdown()
	if r.Enqueue(&Job{Body: []byte{1}}) {
		t.Fatal("关闭后不应入队成功")
	}
	if c.Dropped.Load() != 1 {
		t.Fatalf("dropped=%d, want 1", c.Dropped.Load())
	}
}

// 一路卡住不能拖累另一路：这是 017 拆泳道的核心目的。
func TestLanesAreIsolated(t *testing.T) {
	c := &metrics.Counters{}
	release := make(chan struct{})
	stuck := &slowExporter{name: "stuck", release: release}
	fast := &slowExporter{name: "fast"}
	r := newTestRouter([]Exporter{stuck, fast}, c, 4, 1, nil)

	r.Enqueue(&Job{Body: []byte{1}})
	deadline := time.Now().Add(time.Second)
	for fast.calls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if fast.calls.Load() != 1 {
		t.Fatal("慢下游卡住时，快下游应已完成")
	}
	close(release)
	r.Shutdown()
}

// 队满且开了 spool 时应落盘，而不是只计数。
func TestSpoolOnFullWritesFile(t *testing.T) {
	c := &metrics.Counters{}
	dir := t.TempDir()
	release := make(chan struct{})
	exp := &slowExporter{release: release}
	r := newTestRouter([]Exporter{exp}, c, 1, 1, func(o *Options) {
		o.SpoolOnFull = true
		o.SpoolDir = dir
		o.SpoolMax = 1 << 20
		o.SpoolTTL = time.Hour
	})

	r.Enqueue(&Job{ID: "a", Body: []byte("first")})
	time.Sleep(30 * time.Millisecond) // 让 worker 取走第一条并卡住
	r.Enqueue(&Job{ID: "b", Body: []byte("second")}) // 占满队列
	r.Enqueue(&Job{ID: "c", Body: []byte("third")})  // 应落盘
	time.Sleep(100 * time.Millisecond)

	files, err := os.ReadDir(filepath.Join(dir, exp.Name()))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("期望 spool 目录出现文件")
	}
	close(release)
	r.Shutdown()
}
