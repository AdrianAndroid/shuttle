// Package config 把所有环境变量收进一处。
//
// 约定：缺省值只允许出现在本文件。别处出现硬编码的端口、超时、容量即视为缺陷。
package config

import (
	"fmt"
	"os"
	"strconv"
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

	// OpenVikingURL 为空则该路不注册。写入用 Bearer key，root key 不行。
	OpenVikingURL    string
	OpenVikingKey    string
	OpenVikingPrefix string
	OpenVikingMode   string
	OpenVikingWait   bool

	UpstreamTimeout time.Duration
	QueueSize       int
	Workers         int
	ShutdownGrace   time.Duration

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
		Listen:            getenv("LATTICE_LISTEN", ":8099"),
		UIListen:          getenv("LATTICE_UI_LISTEN", ":8098"),
		UIToken:           os.Getenv("LATTICE_UI_TOKEN"),
		LangfuseURL:       os.Getenv("LANGFUSE_OTLP_URL"),
		LangfusePublicKey: os.Getenv("LANGFUSE_PUBLIC_KEY"),
		LangfuseSecretKey: os.Getenv("LANGFUSE_SECRET_KEY"),
		OpenVikingURL:     os.Getenv("OPENVIKING_URL"),
		OpenVikingKey:     os.Getenv("OPENVIKING_API_KEY"),
		OpenVikingPrefix:  getenv("OPENVIKING_URI_PREFIX", "viking://resources/lattice/traces"),
		OpenVikingMode:    getenv("OPENVIKING_PROCESSING_MODE", "vectors_only"),
		DataDir:           getenv("LATTICE_DATA_DIR", "data"),
		UsageSyncURL:      os.Getenv("LATTICE_USAGE_SYNC_URL"),
		UsageSyncToken:    os.Getenv("LATTICE_USAGE_SYNC_TOKEN"),
	}

	var err error
	if c.UpstreamTimeout, err = getdur("LATTICE_UPSTREAM_TIMEOUT", 2*time.Second); err != nil {
		return c, err
	}
	if c.ShutdownGrace, err = getdur("LATTICE_SHUTDOWN_GRACE", 5*time.Second); err != nil {
		return c, err
	}
	if c.QueueSize, err = getint("LATTICE_QUEUE_SIZE", 2048); err != nil {
		return c, err
	}
	if c.Workers, err = getint("LATTICE_WORKERS", 2); err != nil {
		return c, err
	}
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

// OpenVikingEnabled 表示是否注册 OpenViking 导出路。
func (c Config) OpenVikingEnabled() bool {
	return c.OpenVikingURL != "" && c.OpenVikingKey != ""
}

// LangfuseEnabled 表示是否注册 Langfuse 导出路。
func (c Config) LangfuseEnabled() bool {
	return c.LangfuseURL != "" && c.LangfusePublicKey != "" && c.LangfuseSecretKey != ""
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
