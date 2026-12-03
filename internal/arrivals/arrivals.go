// Package arrivals 记录「每一批到达」的流水：时间戳、字节数、那一刻的队列深度。
//
// 与 dashboard 里每秒一次的时间窗采样不同，这里是**按消息追加**：进来一批记一条。
// 队列深度回答「有没有堵」，这里回答「到底进来了多少、多大、多密」。
//
// 定长 FIFO：容量满后覆盖最老的，内存恒定，不落盘，重启清零。
package arrivals

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// DefaultCapacity 是默认容量（条）。
const DefaultCapacity = 1000

// PreviewMax 是单条 body 片段的最大字符数。
const PreviewMax = 320

// Sample 是一条到达记录。T 为毫秒时间戳，Queue 是这一批进来那一刻的队列深度，
// Preview 是 body 的可读片段（见 PreviewOf），只为让人在面板上看懂"这是什么"。
type Sample struct {
	T       int64  `json:"t"`
	Bytes   int64  `json:"bytes"`
	Queue   int64  `json:"queue"`
	Preview string `json:"preview,omitempty"`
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
func (r *Ring) Push(t int64, bytes, queue int64, preview string) {
	r.mu.Lock()
	r.buf[r.head] = Sample{T: t, Bytes: bytes, Queue: queue, Preview: preview}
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

// PreviewOf 从请求体里提取一段"人看得懂"的片段。
//
// 两种上游发来的东西形态完全不同，分开处理：
//   - JSON（new-api 实际发的就是）：按字段挑重点，输出 `service.name=new-api ·
//     name=chat · model=ark-code-latest`。直接截 JSON 开头只会得到
//     `{"resourceSpans":[{"resource":{"attributes":[{"key":...` 这种样板，
//     每条看起来都一样，等于没信息。
//   - protobuf：只保留连续可打印段（长度 ≥4），用 " | " 连接，span 名、model、
//     session id 这类字符串字段会一个个跳出来。
//
// 扫描到 max 个字符就停，避免大包把热路径拖长。
func PreviewOf(body []byte, max int) string {
	if max <= 0 {
		max = 160
	}
	if trimmed := bytes.TrimSpace(body); len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
		if s := jsonDigest(trimmed); s != "" {
			return clip(s, max)
		}
	}
	return clip(printableRuns(body), max)
}

// attrKeys 是 JSON 里值得显示的字段。OTLP 的属性名、span 名、模型名都在这里。
var attrKeys = map[string]bool{
	"name": true, "model": true, "model_name": true, "version": true,
	"service.name": true, "service.version": true, "scope.name": true,
	"gen_ai.system": true, "gen_ai.request.model": true, "gen_ai.response.model": true,
	"gen_ai.operation.name": true, "gen_ai.request.type": true,
	"session.id": true, "session_id": true, "user.id": true, "user_id": true,
	"http.method": true, "http.route": true, "http.target": true, "url.path": true,
	"llm.model": true, "request.model": true, "provider": true,
}

type jsonPair struct {
	k, v string
	path string // 字段路径，用来区分 scope.name 和 span 的 name
}

// jsonDigest 把 JSON body 压成一行重点字段。没有可用字段时返回空，交给兜底。
func jsonDigest(body []byte) string {
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return ""
	}
	var pairs []jsonPair
	walkJSON(v, "", "", &pairs)

	var parts []string
	seen := map[string]bool{}
	for _, p := range pairs {
		key := strings.ToLower(p.k)
		if !attrKeys[key] {
			continue
		}
		val := strings.TrimSpace(p.v)
		if val == "" || len(val) > 64 {
			continue
		}
		if seen[key+"\x00"+val] {
			continue
		}
		seen[key+"\x00"+val] = true
		label := p.k
		if label == "name" {
			if strings.Contains(p.path, "/scope/") {
				label = "scope"
			} else {
				label = "span"
			}
		}
		parts = append(parts, label+"="+val)
		if len(parts) >= 8 {
			break
		}
	}
	return strings.Join(parts, " · ")
}

// walkJSON 深度优先收集 (字段名, 标量值)。
//
// OTLP 的属性是 {"key":"gen_ai.request.model","value":{"stringValue":"x"}} 这种形状，
// 真实字段名藏在 "key" 的值里，所以这种对象要整体识别，不能按普通 map 递归。
func walkJSON(v any, parent, path string, out *[]jsonPair) {
	switch t := v.(type) {
	case map[string]any:
		if k, ok := t["key"].(string); ok && len(t) <= 3 {
			if vm, ok := t["value"].(map[string]any); ok {
				if s, ok := firstScalar(vm); ok {
					*out = append(*out, jsonPair{k, s, path})
					return
				}
			}
		}
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			walkJSON(t[k], k, path+"/"+k, out)
		}
	case []any:
		for _, e := range t {
			walkJSON(e, parent, path, out)
		}
	case string:
		*out = append(*out, jsonPair{parent, t, path})
	case float64, bool:
		*out = append(*out, jsonPair{parent, fmt.Sprint(t), path})
	}
}

// firstScalar 取 OTLP {"stringValue":"x"} / {"intValue":3} 里的那个值。
func firstScalar(m map[string]any) (string, bool) {
	for _, k := range []string{"stringValue", "intValue", "doubleValue", "boolValue"} {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok {
				return s, true
			}
			return fmt.Sprint(v), true
		}
	}
	return "", false
}

// printableRuns 是 protobuf 的读法：连续可打印段拼起来。
func printableRuns(body []byte) string {
	var runs []string
	var cur []rune
	n := 0

	// 少于 4 个字符的可读段，多半是二进制里恰好落在可打印区间的噪声（ZM、V*），丢掉。
	flush := func() {
		if len(cur) >= 4 {
			runs = append(runs, string(cur))
			n += len(cur)
		}
		cur = cur[:0]
	}

	for _, r := range string(body) {
		// 非法 UTF-8 会解成 U+FFFD，而它算"可打印"，不排掉就是一片 ��。
		if r == utf8.RuneError || r == '\uFFFD' {
			flush()
			continue
		}
		if unicode.IsPrint(r) {
			cur = append(cur, r)
			if n+len(cur) >= 600 {
				break
			}
			continue
		}
		flush()
		if n >= 600 {
			break
		}
	}
	flush()

	return strings.Join(runs, " | ")
}

// clip 按 rune 截断，追加省略号。
func clip(s string, max int) string {
	if rs := []rune(s); len(rs) > max {
		return string(rs[:max]) + "…"
	}
	return s
}
