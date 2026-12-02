// Package logbuf 提供内存环形日志缓冲。
//
// 定位：排障窗口，不是日志系统。重启即清、不落盘、不做检索。
// 长期日志仍然走 docker logs，两边职责不重叠。
package logbuf

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// Record 是一条被缓冲的日志。
type Record struct {
	Time  string `json:"time"`
	Level string `json:"level"`
	Msg   string `json:"msg"`
	Attrs string `json:"attrs,omitempty"`
}

// Ring 是固定容量的环形缓冲，并发安全。
type Ring struct {
	mu   sync.Mutex
	buf  []Record
	next int
	full bool
	subs map[chan Record]struct{}
}

// New 创建容量为 size 的缓冲。
func New(size int) *Ring {
	if size <= 0 {
		size = 1000
	}
	return &Ring{buf: make([]Record, size), subs: map[chan Record]struct{}{}}
}

func (r *Ring) add(rec Record) {
	r.mu.Lock()
	r.buf[r.next] = rec
	r.next = (r.next + 1) % len(r.buf)
	if r.next == 0 {
		r.full = true
	}
	subs := make([]chan Record, 0, len(r.subs))
	for ch := range r.subs {
		subs = append(subs, ch)
	}
	r.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- rec:
		default: // 订阅者太慢就丢，绝不阻塞日志路径
		}
	}
}

// Tail 返回最近 limit 条，按时间正序。
func (r *Ring) Tail(limit int) []Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := len(r.buf)
	if !r.full {
		n = r.next
	}
	if limit <= 0 || limit > n {
		limit = n
	}
	out := make([]Record, 0, limit)
	start := (r.next - limit + len(r.buf)) % len(r.buf)
	if r.full {
		start = (r.next - limit + len(r.buf)) % len(r.buf)
	} else {
		start = n - limit
	}
	for i := 0; i < limit; i++ {
		idx := (start + i) % len(r.buf)
		out = append(out, r.buf[idx])
	}
	return out
}

// Subscribe 订阅新日志，返回通道与取消函数。
func (r *Ring) Subscribe() (<-chan Record, func()) {
	ch := make(chan Record, 64)
	r.mu.Lock()
	r.subs[ch] = struct{}{}
	r.mu.Unlock()

	cancel := func() {
		r.mu.Lock()
		if _, ok := r.subs[ch]; ok {
			delete(r.subs, ch)
			close(ch)
		}
		r.mu.Unlock()
	}
	return ch, cancel
}

// Handler 把 slog 记录同时写入环形缓冲和原始 handler。
type Handler struct {
	inner slog.Handler
	ring  *Ring
	attrs []slog.Attr
}

// NewHandler 包装 inner，使每条日志额外进入 ring。
func NewHandler(inner slog.Handler, ring *Ring) *Handler {
	return &Handler{inner: inner, ring: ring}
}

func (h *Handler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.inner.Enabled(ctx, l)
}

func (h *Handler) Handle(ctx context.Context, r slog.Record) error {
	var b strings.Builder
	for _, a := range h.attrs {
		appendAttr(&b, a)
	}
	r.Attrs(func(a slog.Attr) bool {
		appendAttr(&b, a)
		return true
	})
	h.ring.add(Record{
		Time:  r.Time.Format("15:04:05.000"),
		Level: levelString(r.Level),
		Msg:   r.Message,
		Attrs: b.String(),
	})
	return h.inner.Handle(ctx, r)
}

func (h *Handler) WithAttrs(as []slog.Attr) slog.Handler {
	next := *h
	next.inner = h.inner.WithAttrs(as)
	next.attrs = append(append([]slog.Attr{}, h.attrs...), as...)
	return &next
}

func (h *Handler) WithGroup(name string) slog.Handler {
	next := *h
	next.inner = h.inner.WithGroup(name)
	return &next
}

func appendAttr(b *strings.Builder, a slog.Attr) {
	if b.Len() > 0 {
		b.WriteByte(' ')
	}
	b.WriteString(a.Key)
	b.WriteByte('=')
	b.WriteString(a.Value.String())
}

func levelString(l slog.Level) string {
	switch {
	case l >= slog.LevelError:
		return "ERROR"
	case l >= slog.LevelWarn:
		return "WARN"
	case l >= slog.LevelInfo:
		return "INFO"
	default:
		return "DEBUG"
	}
}

// Since 是给小工具用的时间格式化助手。
func (r Record) Since(t time.Time) time.Duration {
	parsed, err := time.Parse("15:04:05.000", r.Time)
	if err != nil {
		return 0
	}
	now := time.Now()
	ref := time.Date(now.Year(), now.Month(), now.Day(), parsed.Hour(), parsed.Minute(), parsed.Second(), parsed.Nanosecond(), now.Location())
	return now.Sub(ref)
}
