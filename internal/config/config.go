// Package config 把所有环境变量收进一处。
//
// 约定：缺省值只允许出现在本文件。别处出现硬编码的端口、超时、容量即视为缺陷。
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Config 是 shuttle 的全部可调参数。
type Config struct {
	// Listen 是采集监听地址，给 new-api 用的那条。
	Listen string
	// UIListen 是面板与 /metrics 的监听地址。
	UIListen string
	// UIToken 为空时不鉴权；非空时面板路径要求 Bearer token。
	UIToken string

	// LangfuseURL 为空则该路不注册，只收不发。
	LangfuseURL       string
	LangfusePublicKey string
	LangfuseSecretKey string
	// LangfuseRoutes 按来源覆盖 Langfuse 项目凭证，键为小写来源名。
	// 未命中的来源回落到上面的全局配置。
	LangfuseRoutes map[string]LangfuseRoute
	// LangfuseModelRoutes 按模型名（子串）覆盖项目凭证，优先级高于来源路由。
	LangfuseModelRoutes []LangfuseModelRoute

	// OpenVikingURL 为空则该路不注册。写入用 Bearer key，root key 不行。
	OpenVikingURL    string
	OpenVikingKey    string
	OpenVikingPrefix string
	OpenVikingMode   string
	OpenVikingWait   bool

	UpstreamTimeout time.Duration
	// TimeoutBySink 按下游覆盖单次请求超时；未设置的沿用 UpstreamTimeout。
	// embedding 类下游（OpenViking）一次写入远不止 2s，必须单独放宽。
	TimeoutBySink map[string]time.Duration
	// QueueSize 是每一条下游泳道的队列深度（017 起按下游拆队列）。
	QueueSize int
	// Workers 是缺省并发；WorkersBySink 按下游名覆盖。
	Workers       int
	WorkersBySink map[string]int
	ShutdownGrace time.Duration

	// 队满落盘：把队列装不下的批次写进 SpoolDir，后台补投。
	SpoolOnFull   bool
	SpoolDir      string
	SpoolMaxBytes int64
	SpoolTTL      time.Duration

	// 全量存档：每条进来的数据原样落一份，永久保留。
	ArchiveEnabled  bool
	ArchiveCompress bool
	ArchiveDir      string
	ArchiveMaxBytes int64

	// 入口鉴权。默认关闭；填了 token 的来源才校验。
	AuthEnforced bool
	AuthSources  map[string]string

	// MaxBodyBytes 限制单个 OTLP 请求体，防止一个超大 body 吃满内存。
	MaxBodyBytes int64

	// UsageSyncURL / UsageSyncToken 指向 new-api 的用量导出接口；
	// 任一为空则同步按钮禁用、每日任务不跑（实时埋点仍然工作）。
	UsageSyncURL   string
	UsageSyncToken string

	// DataDir 是运行期策略（settings.json / audit.jsonl）的落盘目录。
	// 容器里必须挂可写卷：compose 是 read_only 的。
	DataDir string
}

// Load 读取环境变量并校验。
func Load() (Config, error) {
	c := Config{
		Listen:              getenv("LATTICE_LISTEN", ":8099"),
		UIListen:            getenv("LATTICE_UI_LISTEN", ":8098"),
		UIToken:             os.Getenv("LATTICE_UI_TOKEN"),
		LangfuseURL:         os.Getenv("LANGFUSE_OTLP_URL"),
		LangfusePublicKey:   os.Getenv("LANGFUSE_PUBLIC_KEY"),
		LangfuseSecretKey:   os.Getenv("LANGFUSE_SECRET_KEY"),
		LangfuseRoutes:      parseLangfuseRoutes(os.Getenv("LANGFUSE_ROUTES")),
		LangfuseModelRoutes: parseLangfuseModelRoutes(os.Getenv("LANGFUSE_MODEL_ROUTES")),
		OpenVikingURL:       os.Getenv("OPENVIKING_URL"),
		OpenVikingKey:       os.Getenv("OPENVIKING_API_KEY"),
		OpenVikingPrefix:    getenv("OPENVIKING_URI_PREFIX", "viking://resources/lattice/traces"),
		OpenVikingMode:      getenv("OPENVIKING_PROCESSING_MODE", "vectors_only"),
		DataDir:             getenv("LATTICE_DATA_DIR", "data"),
		UsageSyncURL:        os.Getenv("LATTICE_USAGE_SYNC_URL"),
		UsageSyncToken:      os.Getenv("LATTICE_USAGE_SYNC_TOKEN"),
	}

	var err error
	if c.UpstreamTimeout, err = getdur("LATTICE_UPSTREAM_TIMEOUT", 2*time.Second); err != nil {
		return c, err
	}
	if c.TimeoutBySink, err = loadTimeouts(); err != nil {
		return c, err
	}
	if c.ShutdownGrace, err = getdur("LATTICE_SHUTDOWN_GRACE", 5*time.Second); err != nil {
		return c, err
	}
	if c.QueueSize, err = getint("LATTICE_QUEUE_SIZE", 32768); err != nil {
		return c, err
	}
	if c.Workers, err = getint("LATTICE_WORKERS", 2); err != nil {
		return c, err
	}
	if c.WorkersBySink, err = loadWorkers(c.Workers); err != nil {
		return c, err
	}
	if c.SpoolOnFull, err = getbool("LATTICE_SPOOL_ON_FULL", true); err != nil {
		return c, err
	}
	c.SpoolDir = getenv("LATTICE_SPOOL_DIR", filepath.Join(c.DataDir, "spool"))
	if c.SpoolMaxBytes, err = getint64("LATTICE_SPOOL_MAX_BYTES", 2<<30); err != nil {
		return c, err
	}
	if c.SpoolTTL, err = getdur("LATTICE_SPOOL_TTL", 168*time.Hour); err != nil {
		return c, err
	}
	if c.ArchiveEnabled, err = getbool("LATTICE_ARCHIVE_ENABLED", true); err != nil {
		return c, err
	}
	c.ArchiveDir = getenv("LATTICE_ARCHIVE_DIR", filepath.Join(c.DataDir, "archive"))
	if c.ArchiveCompress, err = getbool("LATTICE_ARCHIVE_COMPRESS", true); err != nil {
		return c, err
	}
	if c.ArchiveMaxBytes, err = getint64("LATTICE_ARCHIVE_MAX_BYTES", 200<<30); err != nil {
		return c, err
	}
	if c.AuthEnforced, err = getbool("LATTICE_AUTH_ENFORCED", false); err != nil {
		return c, err
	}
	c.AuthSources = parseSources(os.Getenv("LATTICE_AUTH_SOURCES"))

	maxBody, err := getint64("LATTICE_MAX_BODY_BYTES", 16<<20)
	if err != nil {
		return c, err
	}
	c.MaxBodyBytes = maxBody

	if c.Listen == c.UIListen {
		return c, fmt.Errorf("LATTICE_LISTEN 与 LATTICE_UI_LISTEN 不能相同（%s）：采集无鉴权，面板要给人看，必须分开", c.Listen)
	}
	if c.QueueSize <= 0 {
		return c, fmt.Errorf("LATTICE_QUEUE_SIZE 必须为正数")
	}
	if c.Workers <= 0 {
		return c, fmt.Errorf("LATTICE_WORKERS 必须为正数")
	}
	if c.UpstreamTimeout <= 0 {
		return c, fmt.Errorf("LATTICE_UPSTREAM_TIMEOUT 必须为正数")
	}
	if c.SpoolMaxBytes <= 0 {
		return c, fmt.Errorf("LATTICE_SPOOL_MAX_BYTES 必须为正数")
	}
	if c.SpoolTTL <= 0 {
		return c, fmt.Errorf("LATTICE_SPOOL_TTL 必须为正数")
	}
	if c.ArchiveMaxBytes <= 0 {
		return c, fmt.Errorf("LATTICE_ARCHIVE_MAX_BYTES 必须为正数")
	}
	if (c.LangfusePublicKey == "") != (c.LangfuseSecretKey == "") {
		return c, fmt.Errorf("LANGFUSE_PUBLIC_KEY 与 LANGFUSE_SECRET_KEY 必须同时设置或同时留空")
	}
	if c.OpenVikingURL != "" && c.OpenVikingKey == "" {
		return c, fmt.Errorf("OPENVIKING_URL 已设置但 OPENVIKING_API_KEY 为空：OpenViking 数据接口需要用户/管理员 key")
	}
	if c.OpenVikingMode != "vectors_only" && c.OpenVikingMode != "semantic_and_vectors" {
		return c, fmt.Errorf("OPENVIKING_PROCESSING_MODE 只能是 vectors_only 或 semantic_and_vectors，当前 %q", c.OpenVikingMode)
	}
	if c.OpenVikingWait, err = getbool("OPENVIKING_WAIT", false); err != nil {
		return c, err
	}
	return c, nil
}

// WorkersFor 返回某一路的并发数：优先按名覆盖，否则用缺省值。
func (c Config) WorkersFor(lane string) int {
	if n, ok := c.WorkersBySink[lane]; ok && n > 0 {
		return n
	}
	return c.Workers
}

// OpenVikingEnabled 表示是否注册 OpenViking 导出路。
func (c Config) OpenVikingEnabled() bool {
	return c.OpenVikingURL != "" && c.OpenVikingKey != ""
}

// LangfuseEnabled 表示是否注册 Langfuse 导出路。
func (c Config) LangfuseEnabled() bool {
	return c.LangfuseURL != "" && c.LangfusePublicKey != "" && c.LangfuseSecretKey != ""
}

// loadWorkers 解析每路并发。形如 LATTICE_WORKERS_LANGFUSE=8。

// loadTimeouts 读 LATTICE_TIMEOUT_<LANE>，未设置记 0（表示沿用缺省）。
func loadTimeouts() (map[string]time.Duration, error) {
	out := map[string]time.Duration{"langfuse": 0, "openviking": 0, "archive": 0}
	for lane := range out {
		key := "LATTICE_TIMEOUT_" + strings.ToUpper(strings.ReplaceAll(lane, "-", "_"))
		d, err := getdur(key, 0)
		if err != nil {
			return nil, err
		}
		if d < 0 {
			return nil, fmt.Errorf("%s 不能为负", key)
		}
		out[lane] = d
	}
	return out, nil
}

// TimeoutFor 返回某一路生效的单次超时。
func (c Config) TimeoutFor(lane string) time.Duration {
	if d, ok := c.TimeoutBySink[lane]; ok && d > 0 {
		return d
	}
	return c.UpstreamTimeout
}

func loadWorkers(def int) (map[string]int, error) {
	out := map[string]int{
		"langfuse":   def,
		"openviking": def,
		"archive":    def,
	}
	for lane := range out {
		key := "LATTICE_WORKERS_" + strings.ToUpper(strings.ReplaceAll(lane, "-", "_"))
		n, err := getint(key, out[lane])
		if err != nil {
			return nil, err
		}
		if n <= 0 {
			return nil, fmt.Errorf("%s 必须为正数", key)
		}
		out[lane] = n
	}
	return out, nil
}

// parseSources 解析 "src=tok,src2=tok2"。空 token 表示该来源不校验。
func parseSources(raw string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, tok, ok := strings.Cut(part, "=")
		if !ok {
			name, tok = part, ""
		}
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		out[name] = strings.TrimSpace(tok)
	}
	return out
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func getdur(k string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(k)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def, fmt.Errorf("%s=%q 不是合法时长：%w", k, v, err)
	}
	return d, nil
}

func getint(k string, def int) (int, error) {
	v := os.Getenv(k)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def, fmt.Errorf("%s=%q 不是合法整数：%w", k, v, err)
	}
	return n, nil
}

func getint64(k string, def int64) (int64, error) {
	v := os.Getenv(k)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def, fmt.Errorf("%s=%q 不是合法整数：%w", k, v, err)
	}
	return n, nil
}

func getbool(k string, def bool) (bool, error) {
	v := os.Getenv(k)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def, fmt.Errorf("%s=%q 不是合法布尔值：%w", k, v, err)
	}
	return b, nil
}

// LangfuseRoute 是某个来源专用的 Langfuse 项目凭证。
type LangfuseRoute struct {
	URL       string
	PublicKey string
	SecretKey string
}

// parseLangfuseRoutes 解析 LANGFUSE_ROUTES。
//
// 形如 doubao=pk-lf-a:sk-lf-a;workbuddy=pk-lf-b:sk-lf-b
// 分号分隔来源，等号分隔来源与凭证，竖线可给该来源单独指定端点：
//
//	doubao=pk-lf-a:sk-lf-a|https://host/api/public/otel/v1/traces
func parseLangfuseRoutes(raw string) map[string]LangfuseRoute {
	out := map[string]LangfuseRoute{}
	for _, item := range strings.Split(raw, ";") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		name, cred, ok := strings.Cut(item, "=")
		if !ok {
			continue
		}
		name = strings.ToLower(strings.TrimSpace(name))
		cred = strings.TrimSpace(cred)
		var url string
		if u, rest, found := strings.Cut(cred, "|"); found {
			url = strings.TrimSpace(u)
			cred = strings.TrimSpace(rest)
		}
		pk, sk, ok := strings.Cut(cred, ":")
		if !ok || name == "" {
			continue
		}
		out[name] = LangfuseRoute{URL: url, PublicKey: strings.TrimSpace(pk), SecretKey: strings.TrimSpace(sk)}
	}
	return out
}

// LangfuseModelRoute 是按模型名分项目的凭证。
type LangfuseModelRoute struct {
	Match     string
	URL       string
	PublicKey string
	SecretKey string
}

// parseLangfuseModelRoutes 解析 LANGFUSE_MODEL_ROUTES。
//
// 形如 embedding=pk-lf-a:sk-lf-a;bge-m3=pk-lf-b:sk-lf-b
// Match 统一转小写，按写入顺序匹配，先命中先用。
func parseLangfuseModelRoutes(raw string) []LangfuseModelRoute {
	var out []LangfuseModelRoute
	for _, item := range strings.Split(raw, ";") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		match, cred, ok := strings.Cut(item, "=")
		if !ok {
			continue
		}
		match = strings.ToLower(strings.TrimSpace(match))
		cred = strings.TrimSpace(cred)
		var url string
		if u, rest, found := strings.Cut(cred, "|"); found {
			url = strings.TrimSpace(u)
			cred = strings.TrimSpace(rest)
		}
		pk, sk, ok := strings.Cut(cred, ":")
		if !ok || match == "" {
			continue
		}
		out = append(out, LangfuseModelRoute{
			Match: match, URL: url,
			PublicKey: strings.TrimSpace(pk), SecretKey: strings.TrimSpace(sk),
		})
	}
	return out
}
