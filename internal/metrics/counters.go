// Package metrics 提供原子计数器。不引 client_golang：
// 只有几个数字，手写文本输出足够，少一棵依赖树。
package metrics

import (
	"fmt"
	"sync/atomic"
)

// Counters 是 shuttle 对外暴露的全部指标。
type Counters struct {
	Received        atomic.Int64
	ReceivedBytes   atomic.Int64
	DecodedFailed   atomic.Int64
	ForwardedOK     atomic.Int64
	ForwardedFailed atomic.Int64
	Dropped         atomic.Int64
	QueueDepth      atomic.Int64
}

// Snapshot 是可序列化的瞬时值。
type Snapshot struct {
	Received        int64 `json:"received"`
	ReceivedBytes   int64 `json:"received_bytes"`
	DecodedFailed   int64 `json:"decoded_failed"`
	ForwardedOK     int64 `json:"forwarded_ok"`
	ForwardedFailed int64 `json:"forwarded_failed"`
	Dropped         int64 `json:"dropped"`
	QueueDepth      int64 `json:"queue_depth"`
}

// Snapshot 读取全部计数器的当前值。
func (c *Counters) Snapshot() Snapshot {
	return Snapshot{
		Received:        c.Received.Load(),
		ReceivedBytes:   c.ReceivedBytes.Load(),
		DecodedFailed:   c.DecodedFailed.Load(),
		ForwardedOK:     c.ForwardedOK.Load(),
		ForwardedFailed: c.ForwardedFailed.Load(),
		Dropped:         c.Dropped.Load(),
		QueueDepth:      c.QueueDepth.Load(),
	}
}

// Text 输出 Prometheus 文本格式（不依赖 expfmt，格式稳定）。
func (c *Counters) Text() string {
	s := c.Snapshot()
	var b []byte
	add := func(name, help string, v int64) {
		b = fmt.Appendf(b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	add("shuttle_received_total", "接收到的 OTLP 请求数", s.Received)
	add("shuttle_received_bytes_total", "接收到的 OTLP 负载字节数", s.ReceivedBytes)
	add("shuttle_decoded_failed_total", "解包失败的请求数", s.DecodedFailed)
	add("shuttle_forwarded_ok_total", "成功导出的批次数", s.ForwardedOK)
	add("shuttle_forwarded_failed_total", "失败的导出次数", s.ForwardedFailed)
	add("shuttle_dropped_total", "队列满而丢弃的批次数", s.Dropped)
	add("shuttle_queue_depth", "当前队列深度", s.QueueDepth)
	return string(b)
}
