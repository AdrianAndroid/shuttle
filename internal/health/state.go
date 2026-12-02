// Package health 维护下游的三态：unknown / alive / dead。
//
// 规则来自 architecture.md §5.3：连续 2 次成功转 alive，连续 2 次失败转 dead，
// 单次结果不改状态，避免隧道抖动导致状态来回跳。
//
// 关键：这里只是「便宜的本地布尔值」，用来省掉注定失败的握手，
// 不用来保证投递成功。投递永远是短超时 + fail-open。
package health

import (
	"sync"
	"time"
)

// State 是下游状态。
type State string

const (
	Unknown State = "unknown"
	Alive   State = "alive"
	Dead    State = "dead"
)

// Tracker 跟踪单个下游的健康状态。
type Tracker struct {
	mu       sync.Mutex
	state    State
	streak   int  // 正数表示连续成功，负数表示连续失败
	lastOK   time.Time
	lastFail time.Time
	threshold int
}

// New 创建一个初始为 unknown 的跟踪器。
func New(threshold int) *Tracker {
	if threshold <= 0 {
		threshold = 2
	}
	return &Tracker{state: Unknown, threshold: threshold}
}

// Success 记录一次成功。
func (t *Tracker) Success() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastOK = time.Now()
	if t.streak < 0 {
		t.streak = 0
	}
	t.streak++
	if t.streak >= t.threshold {
		t.state = Alive
	}
}

// Failure 记录一次失败。
func (t *Tracker) Failure() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastFail = time.Now()
	if t.streak > 0 {
		t.streak = 0
	}
	t.streak--
	if -t.streak >= t.threshold {
		t.state = Dead
	}
}

// State 返回当前状态。
func (t *Tracker) State() State {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state
}

// Report 返回状态与最近成功/失败时间，供 /health 与面板使用。
type Report struct {
	State        State  `json:"state"`
	LastOK       string `json:"last_ok,omitempty"`
	LastFailure  string `json:"last_failure,omitempty"`
}

// Report 汇总当前状态。
func (t *Tracker) Report() Report {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := Report{State: t.state}
	if !t.lastOK.IsZero() {
		r.LastOK = t.lastOK.Format(time.RFC3339)
	}
	if !t.lastFail.IsZero() {
		r.LastFailure = t.lastFail.Format(time.RFC3339)
	}
	return r
}
