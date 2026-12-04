// Package server 组装两条 listener：采集与面板。
//
// 端口必须分开：/v1/traces 无鉴权，只给 new-api 直连；
// 面板与 /metrics 要给人看，将来可能挂反代。共用一个端口意味着
// 「为了打开面板做的任何反代」都会顺带把无鉴权写入口拖到公网。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/arrivals"
	"github.com/adrianandroid/lattice/shuttle/internal/config"
	"github.com/adrianandroid/lattice/shuttle/internal/dashboard"
	"github.com/adrianandroid/lattice/shuttle/internal/health"
	"github.com/adrianandroid/lattice/shuttle/internal/ingest"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/usage"
	"github.com/adrianandroid/lattice/shuttle/internal/version"
)

// Server 持有两条 listener 与共享状态。
type Server struct {
	cfg      config.Config
	log      *slog.Logger
	counters *metrics.Counters
	router   *route.Router
	dash     *dashboard.Server

	ingestSrv *http.Server
	uiSrv     *http.Server

	shutting  atomic.Bool
	startedAt time.Time
	errCh     chan error
}

// New 组装服务，不启动。
func New(
	cfg config.Config,
	log *slog.Logger,
	counters *metrics.Counters,
	router *route.Router,
	dash *dashboard.Server,
	arrivals *arrivals.Ring,
	usageStore *usage.Store,
) *Server {
	s := &Server{
		cfg:       cfg,
		log:       log,
		counters:  counters,
		router:    router,
		dash:      dash,
		startedAt: time.Now(),
		errCh:     make(chan error, 2),
	}

	ingestMux := http.NewServeMux()
	ingestHandler := &ingest.Handler{
		Router:   router,
		Counters: counters,
		Arrivals: arrivals,
		Usage:    usageStore,
		MaxBody:  cfg.MaxBodyBytes,
		Log:      log,
	}
	ingestMux.Handle("POST /v1/traces", ingestHandler)
	ingestMux.Handle("POST /ingest/", &ingest.Generic{
		Router:   router,
		Counters: counters,
		MaxBody:  cfg.MaxBodyBytes,
		Log:      log,
	})
	ingestMux.HandleFunc("GET /health", s.handleHealth)
	ingestMux.HandleFunc("/", notFound)

	uiMux := http.NewServeMux()
	dash.Register(uiMux)
	uiMux.HandleFunc("GET /health", s.handleHealth)
	uiMux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(counters.Text()))
	})

	// 采集口的鉴权默认关闭；开了之后只校验「配了 token 的来源」。
	var ingestHandlerAll http.Handler = ingestMux
	if cfg.AuthEnforced {
		ingestHandlerAll = sourceAuth(cfg.AuthSources, ingestMux)
	}

	var uiHandler http.Handler = uiMux
	if cfg.UIToken != "" {
		uiHandler = bearerAuth(cfg.UIToken, uiMux)
	}

	s.ingestSrv = &http.Server{
		Addr:              cfg.Listen,
		Handler:           ingestHandlerAll,
		ReadHeaderTimeout: 5 * time.Second,
	}
	s.uiSrv = &http.Server{
		Addr:              cfg.UIListen,
		Handler:           uiHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

func notFound(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "not found", http.StatusNotFound)
}

// bearerAuth 保护面板。GET /health 永远豁免：探活不该被 token 挡住。
func bearerAuth(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") || strings.TrimPrefix(auth, "Bearer ") != token {
			w.Header().Set("WWW-Authenticate", `Bearer realm="shuttle"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// sourceAuth 按来源校验 token。
//
// 语义（017）：未列出的来源放行；列出的但 token 为空放行；
// 只有「列出来且填了 token」的来源才要求 Bearer / X-Shuttle-Token。
// 默认不启用，方便内网自用。
func sourceAuth(sources map[string]string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		src := ingest.SourceOf(r, "new-api")
		want, listed := sources[src]
		if !listed || want == "" {
			next.ServeHTTP(w, r)
			return
		}
		got := r.Header.Get("X-Shuttle-Token")
		if got == "" {
			got = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		}
		if got != want {
			w.Header().Set("WWW-Authenticate", `Bearer realm="shuttle"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Start 启动两条 listener，任一失败会通过 Errors 返回。
func (s *Server) Start() {
	go func() {
		s.log.Info("采集监听启动", "addr", s.cfg.Listen)
		if err := s.ingestSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.errCh <- err
		}
	}()
	go func() {
		s.log.Info("面板监听启动", "addr", s.cfg.UIListen, "auth", s.cfg.UIToken != "")
		if err := s.uiSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.errCh <- err
		}
	}()
}

// Errors 返回监听错误。
func (s *Server) Errors() <-chan error { return s.errCh }

// BeginShutdown 立即把 /health 切成 503，让上游停止投递。
func (s *Server) BeginShutdown() {
	s.shutting.Store(true)
}

// Shutdown 关闭两条 listener。
func (s *Server) Shutdown(ctx context.Context) {
	_ = s.ingestSrv.Shutdown(ctx)
	_ = s.uiSrv.Shutdown(ctx)
}

type healthPayload struct {
	Status     string                   `json:"status"`
	Shutdown   bool                     `json:"shutdown"`
	Version    string                   `json:"version"`
	Uptime     string                   `json:"uptime"`
	Downstream map[string]health.Report `json:"downstream"`
	Counters   metrics.Snapshot         `json:"counters"`
}

// handleHealth 恒 200（关闭中 503）。
//
// 下游挂不是 shuttle 挂。混为一谈会让上游把局部故障放大成全局静默。
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	status := http.StatusOK
	state := "ok"
	if s.shutting.Load() {
		status = http.StatusServiceUnavailable
		state = "shutting_down"
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(healthPayload{
		Status:     state,
		Shutdown:   s.shutting.Load(),
		Version:    version.String(),
		Uptime:     time.Since(s.startedAt).Truncate(time.Second).String(),
		Downstream: s.router.Downstreams(),
		Counters:   s.counters.Snapshot(),
	})
}
