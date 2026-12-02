// Package dashboard 提供只读监控面板：队列曲线、计数器、下游状态、内存日志。
//
// 刻意不做的事：启停服务、改配置、清计数、浏览 trace 内容。
// 服务本身无状态，写入口只会多一个需要鉴权的攻击面。
package dashboard

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/health"
	"github.com/adrianandroid/lattice/shuttle/internal/logbuf"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
)

//go:embed web
var webFS embed.FS

// Sample 是 1 秒一次的快照点。
type Sample struct {
	T          int64 `json:"t"`
	Received   int64 `json:"received"`
	Dropped    int64 `json:"dropped"`
	OK         int64 `json:"forwarded_ok"`
	Failed     int64 `json:"forwarded_failed"`
	QueueDepth int64 `json:"queue_depth"`
}

// Server 是面板的 HTTP 层。
type Server struct {
	mu       sync.RWMutex
	samples  []Sample
	capacity int

	counters *metrics.Counters
	router   *route.Router
	tracker  *health.Tracker
	logs     *logbuf.Ring
	version  string
}

// New 创建面板。每秒采样一次，保留 300 点（5 分钟）。
func New(c *metrics.Counters, r *route.Router, t *health.Tracker, logs *logbuf.Ring, version string) *Server {
	s := &Server{
		samples:  make([]Sample, 0, 300),
		capacity: 300,
		counters: c,
		router:   r,
		tracker:  t,
		logs:     logs,
		version:  version,
	}
	go s.sampleLoop()
	return s
}

func (s *Server) sampleLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for range ticker.C {
		snap := s.counters.Snapshot()
		s.mu.Lock()
		if len(s.samples) == s.capacity {
			copy(s.samples, s.samples[1:])
			s.samples = s.samples[:len(s.samples)-1]
		}
		s.samples = append(s.samples, Sample{
			T:          time.Now().UnixMilli(),
			Received:   snap.Received,
			Dropped:    snap.Dropped,
			OK:         snap.ForwardedOK,
			Failed:     snap.ForwardedFailed,
			QueueDepth: int64(s.router.Depth()),
		})
		s.mu.Unlock()
	}
}

// Register 把面板路由挂到 mux 上（不含 /health，由 server 统一提供）。
func (s *Server) Register(mux *http.ServeMux) {
	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		panic(err)
	}
	mux.Handle("/", http.FileServer(http.FS(sub)))
	mux.HandleFunc("/api/snapshot", s.handleSnapshot)
	mux.HandleFunc("/api/logs", s.handleLogs)
	mux.HandleFunc("/api/logs/stream", s.handleLogStream)
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	samples := make([]Sample, len(s.samples))
	copy(samples, s.samples)
	s.mu.RUnlock()

	resp := map[string]any{
		"samples":    samples,
		"counters":   s.counters.Snapshot(),
		"downstream": s.tracker.Report(),
		"exporters":  s.router.ExporterStats(),
		"version":    s.version,
		"uptime":     time.Since(startedAt).Truncate(time.Second).String(),
	}
	writeJSON(w, resp)
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	writeJSON(w, map[string]any{"logs": s.logs.Tail(limit)})
}

func (s *Server) handleLogStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "不支持流式输出", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	for _, rec := range s.logs.Tail(100) {
		writeEvent(w, rec)
	}
	flusher.Flush()

	ch, cancel := s.logs.Subscribe()
	defer cancel()

	keepAlive := time.NewTicker(15 * time.Second)
	defer keepAlive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case rec, ok := <-ch:
			if !ok {
				return
			}
			writeEvent(w, rec)
			flusher.Flush()
		case <-keepAlive.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

func writeEvent(w http.ResponseWriter, rec logbuf.Record) {
	b, _ := json.Marshal(rec)
	fmt.Fprintf(w, "data: %s\n\n", b)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

var startedAt = time.Now()
