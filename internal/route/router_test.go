package route

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/health"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
)

type slowExporter struct {
	release chan struct{}
	calls   atomic.Int64
	fail    bool
}

func (s *slowExporter) Name() string { return "slow" }

func (s *slowExporter) Export(ctx context.Context, j Job) error {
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

// 队列满立即返回 false，绝不阻塞调用方。
func TestEnqueueNeverBlocks(t *testing.T) {
	c := &metrics.Counters{}
	release := make(chan struct{})
	exp := &slowExporter{release: release}
	r := New(1, 1, []Exporter{exp}, health.New(2), c, time.Second, 50*time.Millisecond, quietLogger())

	// 第一条被 worker 取走后卡在导出里，第二条占满队列，第三条必须立刻被丢。
	if !r.Enqueue(Job{Body: []byte{1}}) {
		t.Fatal("第一条应入队成功")
	}
	time.Sleep(20 * time.Millisecond)

	start := time.Now()
	for i := 0; i < 10; i++ {
		r.Enqueue(Job{Body: []byte{1}})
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
	r := New(16, 2, []Exporter{exp}, health.New(2), c, time.Second, 2*time.Second, quietLogger())

	for i := 0; i < 10; i++ {
		r.Enqueue(Job{Body: []byte{1}})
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
	tr := health.New(2)
	exp := &slowExporter{fail: true}
	r := New(8, 1, []Exporter{exp}, tr, c, time.Second, time.Second, quietLogger())

	r.Enqueue(Job{Body: []byte{1}})
	r.Enqueue(Job{Body: []byte{1}})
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
	r := New(4, 1, nil, health.New(2), c, time.Second, time.Second, quietLogger())
	r.Shutdown()
	if r.Enqueue(Job{Body: []byte{1}}) {
		t.Fatal("关闭后不应入队成功")
	}
	if c.Dropped.Load() != 1 {
		t.Fatalf("dropped=%d, want 1", c.Dropped.Load())
	}
}
