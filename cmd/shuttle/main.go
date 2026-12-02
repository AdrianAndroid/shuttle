// Command shuttle 是 Lattice 的收集节点：接收 OTLP，向 Langfuse 与
// （阶段 3 之后）OpenViking 分发。旁路、异步、fail-open。
//
// 子命令：
//
//	shuttle              启动服务
//	shuttle healthcheck  探测自身 /health，容器健康检查用（distroless 里没有 curl）
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/config"
	"github.com/adrianandroid/lattice/shuttle/internal/dashboard"
	"github.com/adrianandroid/lattice/shuttle/internal/export"
	"github.com/adrianandroid/lattice/shuttle/internal/health"
	"github.com/adrianandroid/lattice/shuttle/internal/logbuf"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/server"
	"github.com/adrianandroid/lattice/shuttle/internal/version"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}

	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "启动失败:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ring := logbuf.New(1000)
	base := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	log := slog.New(logbuf.NewHandler(base, ring))
	slog.SetDefault(log)

	log.Info("shuttle 启动", "version", version.String(), "listen", cfg.Listen, "ui", cfg.UIListen)

	counters := &metrics.Counters{}
	tracker := health.New(2)

	var exporters []route.Exporter
	if cfg.LangfuseEnabled() {
		exporters = append(exporters, export.NewLangfuse(
			cfg.LangfuseURL, cfg.LangfusePublicKey, cfg.LangfuseSecretKey, cfg.UpstreamTimeout))
		log.Info("已注册 Langfuse 导出", "url", cfg.LangfuseURL, "timeout", cfg.UpstreamTimeout)
	} else {
		// 未配端点时整体 no-op：网关行为与没有 Lattice 完全一致。
		log.Info("未配置 Langfuse 端点，只接收不转发")
	}

	// 第二路：同一条 span 另存一份到 OpenViking，供语义检索。
	// 两路互相独立：一路失败只计数，不影响另一路，也不影响响应。
	if cfg.OpenVikingEnabled() {
		exporters = append(exporters, export.NewOpenViking(
			cfg.OpenVikingURL, cfg.OpenVikingKey, cfg.OpenVikingPrefix,
			cfg.OpenVikingMode, cfg.OpenVikingWait, cfg.UpstreamTimeout))
		log.Info("已注册 OpenViking 导出", "url", cfg.OpenVikingURL,
			"prefix", cfg.OpenVikingPrefix, "mode", cfg.OpenVikingMode)
	} else {
		log.Info("未配置 OpenViking 端点，该路不导出")
	}

	router := route.New(cfg.QueueSize, cfg.Workers, exporters, tracker, counters,
		cfg.UpstreamTimeout, cfg.ShutdownGrace, log)

	dash := dashboard.New(counters, router, tracker, ring, version.String())
	srv := server.New(cfg, log, counters, tracker, router, dash)
	srv.Start()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)

	select {
	case s := <-sig:
		log.Info("收到退出信号", "signal", s.String())
	case err := <-srv.Errors():
		log.Error("监听失败", "err", err)
		srv.BeginShutdown()
		router.Shutdown()
		return err
	}

	// 顺序不能变：先让上游停止投递，再关 listener，最后冲刷队列。
	srv.BeginShutdown()
	log.Info("已进入关闭流程，/health 转 503")

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
	defer cancel()
	srv.Shutdown(ctx)
	router.Shutdown()

	log.Info("退出，退出码 0")
	return nil
}

// healthcheck 供容器健康检查使用：GET /health，200 则退 0。
func healthcheck() int {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	addr := probeAddr(cfg.Listen)

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + addr + "/health")
	if err != nil {
		fmt.Fprintln(os.Stderr, "healthcheck 失败:", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "healthcheck 状态码 %d\n", resp.StatusCode)
		return 1
	}
	return 0
}

// probeAddr 把监听地址换成可拨的地址（:8099 → 127.0.0.1:8099）。
func probeAddr(listen string) string {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return listen
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	if strings.HasPrefix(port, ":") {
		port = strings.TrimPrefix(port, ":")
	}
	if _, err := strconv.Atoi(port); err != nil {
		return listen
	}
	return net.JoinHostPort(host, port)
}

var _ = errors.Is
