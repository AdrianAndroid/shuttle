// Package dashboard 提供监控面板与设置页：队列曲线、计数器、下游状态、
// 内存日志，以及两路下游的运行期配置。
//
// 边界：
//   - 不做启停服务、不清计数、不浏览 trace 正文；
//   - 设置写接口要求额外的写令牌（X-Write-Token），查看口令拿到也改不了；
//   - 写接口只改 data/settings.json，进程内通过原子指针热生效。
package dashboard

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/arrivals"
	"github.com/adrianandroid/lattice/shuttle/internal/health"
	"github.com/adrianandroid/lattice/shuttle/internal/logbuf"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/settings"
	"github.com/adrianandroid/lattice/shuttle/internal/usage"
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
	store    *settings.Store
	arrivals *arrivals.Ring
	usage    *usage.Store
	syncer   *usage.Syncer
}

// New 创建面板。每秒采样一次，保留 300 点（5 分钟）；
// 另持有到达流水环形（按消息追加，见 openspec 010）。
func New(c *metrics.Counters, r *route.Router, t *health.Tracker, logs *logbuf.Ring, version string, store *settings.Store, arr *arrivals.Ring, usageStore *usage.Store, syncer *usage.Syncer) *Server {
	s := &Server{
		samples:  make([]Sample, 0, 300),
		capacity: 300,
		counters: c,
		router:   r,
		tracker:  t,
		logs:     logs,
		version:  version,
		store:    store,
		arrivals: arr,
		usage:    usageStore,
		syncer:   syncer,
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

	mux.HandleFunc("GET /api/settings", s.handleSettingsView)
	mux.HandleFunc("PUT /api/settings/openviking", s.handleSaveOpenViking)
	mux.HandleFunc("PUT /api/settings/langfuse", s.handleSaveLangfuse)
	mux.HandleFunc("POST /api/settings/openviking/reset", s.handleResetOpenViking)
	mux.HandleFunc("POST /api/settings/langfuse/reset", s.handleResetLangfuse)
	mux.HandleFunc("POST /api/settings/preview", s.handlePreview)
	mux.HandleFunc("POST /api/settings/probe", s.handleProbe)
	mux.HandleFunc("GET /api/settings/audit", s.handleAudit)
	mux.HandleFunc("POST /api/settings/write-token", s.handleRotateToken)

	mux.HandleFunc("GET /api/usage", s.handleUsage)
	mux.HandleFunc("POST /api/usage/sync", s.handleUsageSync)
	mux.HandleFunc("GET /api/usage/status", s.handleUsageStatus)
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	samples := make([]Sample, len(s.samples))
	copy(samples, s.samples)
	s.mu.RUnlock()

	arrSamples, arrFilled := []arrivals.Sample{}, 0
	arrCapacity := 0
	if s.arrivals != nil {
		arrSamples, arrFilled = s.arrivals.Snapshot()
		arrCapacity = s.arrivals.Capacity()
	}

	resp := map[string]any{
		"arrivals": map[string]any{
			"capacity": arrCapacity,
			"filled":   arrFilled,
			"samples":  arrSamples,
		},
		"samples":    samples,
		"counters":   s.counters.Snapshot(),
		"downstream": s.router.Downstreams(),
		"exporters":     s.router.ExporterStats(),
		"spool":         s.router.SpoolStats(),
		"depth_by_lane": s.router.DepthByLane(),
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

// ---- 设置页 ----

// requireWrite 校验写令牌。它是设置页唯一的写保护：
// 查看口令（反代 Basic Auth 或 Bearer）拿到也改不了配置。
func (s *Server) requireWrite(w http.ResponseWriter, r *http.Request) bool {
	tok := r.Header.Get("X-Write-Token")
	if s.store == nil {
		writeErr(w, http.StatusServiceUnavailable, "配置存储未启用")
		return false
	}
	if !s.store.CheckWriteToken(tok) {
		writeErr(w, http.StatusUnauthorized, "写令牌无效或缺失")
		return false
	}
	return true
}

func (s *Server) handleSettingsView(w http.ResponseWriter, r *http.Request) {
	if s.store == nil {
		writeErr(w, http.StatusServiceUnavailable, "配置存储未启用")
		return
	}
	writeJSON(w, map[string]any{
		"settings": s.store.View(),
		"audit":    s.store.Audit(20),
	})
}

func (s *Server) handleSaveOpenViking(w http.ResponseWriter, r *http.Request) {
	if !s.requireWrite(w, r) {
		return
	}
	var p settings.OpenVikingPatch
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&p); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON: "+err.Error())
		return
	}
	if err := s.store.SaveOpenViking(p); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]any{"ok": true, "settings": s.store.View()})
}

func (s *Server) handleSaveLangfuse(w http.ResponseWriter, r *http.Request) {
	if !s.requireWrite(w, r) {
		return
	}
	var p settings.LangfusePatch
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&p); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON: "+err.Error())
		return
	}
	if err := s.store.SaveLangfuse(p); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]any{"ok": true, "settings": s.store.View()})
}

func (s *Server) handleResetOpenViking(w http.ResponseWriter, r *http.Request) {
	if !s.requireWrite(w, r) {
		return
	}
	if err := s.store.ResetOpenViking(actorOf(r)); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]any{"ok": true, "settings": s.store.View()})
}

func (s *Server) handleResetLangfuse(w http.ResponseWriter, r *http.Request) {
	if !s.requireWrite(w, r) {
		return
	}
	if err := s.store.ResetLangfuse(actorOf(r)); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]any{"ok": true, "settings": s.store.View()})
}

// handlePreview 试算：给定模型名，返回命中的规则与是否会被排除。
func (s *Server) handlePreview(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Model string `json:"model"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON")
		return
	}
	snap := s.store.Snapshot()
	rule, hit := settings.MatchExclude(body.Model, snap.OpenViking.Exclude)
	writeJSON(w, map[string]any{
		"model":    body.Model,
		"excluded": hit,
		"rule":     rule,
		"rules":    snap.OpenViking.Exclude,
	})
}

// handleProbe 测试连接。只读探活，绝不写数据。
func (s *Server) handleProbe(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Target string `json:"target"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	snap := s.store.Snapshot()
	switch body.Target {
	case "openviking":
		writeJSON(w, settings.ProbeOpenViking(ctx, snap.OpenViking.URL))
	case "langfuse":
		writeJSON(w, settings.ProbeLangfuse(ctx, snap.Langfuse.URL))
	default:
		writeErr(w, http.StatusBadRequest, "target 只能是 openviking 或 langfuse")
	}
}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request) {
	n := 20
	if v := r.URL.Query().Get("limit"); v != "" {
		if x, err := strconv.Atoi(v); err == nil && x > 0 && x <= 1000 {
			n = x
		}
	}
	writeJSON(w, map[string]any{"audit": s.store.Audit(n)})
}

func (s *Server) handleRotateToken(w http.ResponseWriter, r *http.Request) {
	if !s.requireWrite(w, r) {
		return
	}
	tok, err := s.store.RotateWriteToken()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	// 明文只在这里返回一次。
	writeJSON(w, map[string]any{"ok": true, "write_token": tok})
}

func actorOf(r *http.Request) string {
	if a := r.Header.Get("X-Actor"); a != "" {
		return a
	}
	return "panel"
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": msg})
}
