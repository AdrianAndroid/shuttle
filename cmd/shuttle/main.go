// Command shuttle 是 Lattice 的收集节点：接收 OTLP，向 Langfuse 与
// OpenViking 分发。旁路、异步、fail-open。
//
// 子命令：
//
//	shuttle              启动服务
//	shuttle healthcheck  探测自身 /health，容器健康检查用（distroless 里没有 curl）
//	shuttle token        打印当前设置页写令牌（需要能读 data 目录，等价管理员权限）
package main

import (
	"context"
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

	"github.com/adrianandroid/lattice/shuttle/internal/arrivals"
	"github.com/adrianandroid/lattice/shuttle/internal/config"
	"github.com/adrianandroid/lattice/shuttle/internal/dashboard"
	"github.com/adrianandroid/lattice/shuttle/internal/export"
	"github.com/adrianandroid/lattice/shuttle/internal/logbuf"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/server"
	"github.com/adrianandroid/lattice/shuttle/internal/settings"
	"github.com/adrianandroid/lattice/shuttle/internal/usage"
	"github.com/adrianandroid/lattice/shuttle/internal/version"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "healthcheck":
			os.Exit(healthcheck())
		case "token":
			os.Exit(printToken())
		}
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

	// 运行期策略：settings.json 覆盖环境变量，面板写盘后原子热生效。
	store, err := settings.New(cfg, cfg.DataDir)
	if err != nil {
		return fmt.Errorf("加载运行期配置失败: %w", err)
	}
	if warn := store.PermWarn(); warn != "" {
		log.Warn("配置文件权限过宽", "detail", warn)
	}
	if tok := store.NewlyIssued(); tok != "" {
		// 明文只在这里出现一次：页面上「重置令牌」会再发一次新的。
		log.Warn("首次生成设置页写令牌，只显示这一次，请自行保存", "write_token", tok)
	}
	snap := store.Snapshot()
	log.Info("运行期配置已加载", "data_dir", cfg.DataDir,
		"openviking", snap.OpenViking.URL, "langfuse", snap.Langfuse.URL,
		"openviking_enabled", snap.OpenViking.Enabled(), "langfuse_enabled", snap.Langfuse.Enabled(),
		"queue", cfg.QueueSize, "spool", cfg.SpoolDir,
		"archive", cfg.ArchiveDir, "archive_enabled", cfg.ArchiveEnabled)

	// 两路导出器恒定注册：是否投递由配置快照决定（未启用直接 ErrSkip）。
	// 这样面板填上地址就能立刻生效，不用重启容器。
	lf := export.NewLangfuse("", "", "", cfg.TimeoutFor("langfuse"))
	if len(cfg.LangfuseRoutes) > 0 {
		routes := make(map[string]export.LangfuseCred, len(cfg.LangfuseRoutes))
		for k, v := range cfg.LangfuseRoutes {
			routes[k] = export.LangfuseCred{URL: v.URL, PublicKey: v.PublicKey, SecretKey: v.SecretKey}
		}
		lf.SetRoutes(routes)
	}
	if len(cfg.LangfuseModelRoutes) > 0 {
		mr := make([]export.ModelRoute, 0, len(cfg.LangfuseModelRoutes))
		for _, v := range cfg.LangfuseModelRoutes {
			mr = append(mr, export.ModelRoute{Match: v.Match, Cred: export.LangfuseCred{
				URL: v.URL, PublicKey: v.PublicKey, SecretKey: v.SecretKey}})
		}
		lf.SetModelRoutes(mr)
	}
	lf.Store = store
	ov := export.NewOpenViking("", "", "", "", false, cfg.TimeoutFor("openviking"))
	ov.Store = store

	ar := export.NewArchive(cfg.ArchiveDir, cfg.ArchiveEnabled, cfg.ArchiveCompress, cfg.ArchiveMaxBytes)

	exporters := []route.Exporter{lf, ov, ar}

	router := route.New(exporters, counters, route.Options{
		QueueSize:   cfg.QueueSize,
		Workers:     cfg.WorkersFor,
		Timeout:     cfg.UpstreamTimeout,
		Timeouts:    cfg.TimeoutFor,
		Grace:       cfg.ShutdownGrace,
		SpoolOnFull: cfg.SpoolOnFull,
		SpoolDir:    cfg.SpoolDir,
		SpoolMax:    cfg.SpoolMaxBytes,
		SpoolTTL:    cfg.SpoolTTL,
		Log:         log,
	})

	// 用量统计：按天 JSONL 落盘，独立于 new-api 的日志生命周期（openspec 016）。
	usageStore, err := usage.New(cfg.DataDir, log)
	if err != nil {
		return fmt.Errorf("初始化用量统计失败: %w", err)
	}
	defer usageStore.Close()

	syncer := &usage.Syncer{
		BaseURL: cfg.UsageSyncURL,
		Token:   cfg.UsageSyncToken,
		Store:   usageStore,
		Log:     log,
	}
	(&usage.Scheduler{Syncer: syncer, Log: log}).Start(context.Background())

	// 到达流水：按消息追加的定长环形，满了覆盖最老的（openspec 010）。
	arrivalRing := arrivals.New(arrivals.DefaultCapacity)

	dash := dashboard.New(counters, router, router.Tracker("langfuse"), ring, version.String(), store, arrivalRing, usageStore, syncer)
	srv := server.New(cfg, log, counters, router, dash, arrivalRing, usageStore)
	srv.Start()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)

	for {
		select {
		case s := <-sig:
			if s == syscall.SIGHUP {
				// 直接改文件的人不用重启容器：重载失败保留旧快照。
				if err := store.Reload(); err != nil {
					log.Error("重载配置失败，保持旧配置", "err", err)
				} else {
					log.Info("已从 settings.json 重载配置")
				}
				continue
			}
			log.Info("收到退出信号", "signal", s.String())
		case err := <-srv.Errors():
			log.Error("监听失败", "err", err)
			srv.BeginShutdown()
			router.Shutdown()
			return err
		}
		break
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

// printToken 打印当前写令牌。
//
// 这是找回令牌的唯一途径：令牌明文不落日志（只在首次生成 / 重置时出现一次），
// 也不经任何 HTTP 接口返回。能执行这个命令，等价于已经能读容器里的密钥文件。
func printToken() int {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	store, err := settings.New(cfg, cfg.DataDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "读取配置失败:", err)
		return 1
	}
	fmt.Println(store.WriteToken())
	return 0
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
