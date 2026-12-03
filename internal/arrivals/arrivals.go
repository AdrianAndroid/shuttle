// Package arrivals 记录「每一批到达」的流水：时间戳、字节数、那一刻的队列深度。
//
// 与 dashboard 里每秒一次的时间窗采样不同，这里是**按消息追加**：进来一批记一条。
// 队列深度回答「有没有堵」，这里回答「到底进来了多少、多大、多密」。
//
// 定长 FIFO：容量满后覆盖最老的，内存恒定，不落盘，重启清零。
package arrivals

import "sync"

// DefaultCapacity 是默认容量（条）。
const DefaultCapacity = 1000

// Sample 是一条到达记录。T 为毫秒时间戳，Queue 是这一批进来那一刻的队列深度。
type Sample struct {
	T     int64 `json:"t"`
	Bytes int64 `json:"bytes"`
	Queue int64 `json:"queue"`
}

// Ring 是并发安全的定长环形缓冲。
//
// 写入发生在接收协程（new-api 的请求协程）里，所以临界区必须极小：
// 一次结构体拷贝 + 两次取模，无分配、无 IO、无 channel 往返。
// 这样也就不存在「采样被丢弃」的情况，图上的条数恒等于累计 received。
type Ring struct {
	capacity int

	mu   sync.Mutex
	buf  []Sample
	head int // 下一个写入位置
	size int // 已填充条数，最多 capacity
}

// New 创建环形缓冲。capacity <= 0 时回落 DefaultCapacity。
func New(capacity int) *Ring {
	if capacity <= 0 {
		capacity = DefaultCapacity
	}
	return &Ring{capacity: capacity, buf: make([]Sample, capacity)}
}

// Capacity 返回容量（条）。
func (r *Ring) Capacity() int { return r.capacity }

// Push 追加一条到达记录。满了覆盖最老的一条。
func (r *Ring) Push(t int64, bytes, queue int64) {
	r.mu.Lock()
	r.buf[r.head] = Sample{T: t, Bytes: bytes, Queue: queue}
	r.head = (r.head + 1) % r.capacity
	if r.size < r.capacity {
		r.size++
	}
	r.mu.Unlock()
}

// Snapshot 返回按时间正序（最老 → 最新）的副本与已填充条数。
//
// 返回新切片：面板要序列化它，不能把内部数组泄出去。
func (r *Ring) Snapshot() ([]Sample, int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]Sample, r.size)
	start := (r.head - r.size + r.capacity) % r.capacity
	for i := 0; i < r.size; i++ {
		out[i] = r.buf[(start+i)%r.capacity]
	}
	return out, r.size
}
