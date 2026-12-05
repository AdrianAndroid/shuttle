// Package export 实现各路下游的导出。
package export

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/settings"
)

// LangfuseCred 是某个来源专用的 Langfuse 项目凭证。
//
// Langfuse 的「项目」完全由 Basic Auth 里的 project key 决定：同一对
// pk/sk 永远落进同一个项目。所以「按来源分项目」在这里就等价于
// 「按来源换一对 key」，不需要 Langfuse 侧做任何改造。
type LangfuseCred struct {
	URL       string
	PublicKey string
	SecretKey string
}

// Langfuse 把原始 OTLP 负载原样转发给 Langfuse 的 OTLP 端点。
//
// 三个行为不可改：
//   - 字节原样透传，不重新序列化；
//   - 超时短（默认 2s），不继承请求生命周期；
//   - 不重试。下游是每天关机 6 小时的台式机，「抖动」是常态。
type Langfuse struct {
	URL       string
	PublicKey string
	SecretKey string
	// Routes 按来源覆盖凭证；未命中的来源回落到全局配置。
	Routes map[string]LangfuseCred
	Client *http.Client
	// Store 非空时每次导出读原子快照，面板改地址后立即生效。
	Store *settings.Store

	mu     sync.Mutex
	perSrc map[string]*atomic.Int64
}

// NewLangfuse 构造导出器。timeout 作用于单次请求。
func NewLangfuse(url, publicKey, secretKey string, timeout time.Duration) *Langfuse {
	return &Langfuse{
		URL:       url,
		PublicKey: publicKey,
		SecretKey: secretKey,
		perSrc:    map[string]*atomic.Int64{},
		Client: &http.Client{
			Timeout: timeout,
			// 不复用连接池以外的任何状态：每批独立超时。
			Transport: &http.Transport{
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

// SetRoutes 设置按来源的项目路由。键统一小写，空值项直接丢弃。
func (l *Langfuse) SetRoutes(routes map[string]LangfuseCred) {
	l.mu.Lock()
	defer l.mu.Unlock()
	clean := make(map[string]LangfuseCred, len(routes))
	for k, v := range routes {
		k = strings.ToLower(strings.TrimSpace(k))
		if k == "" || v.PublicKey == "" || v.SecretKey == "" {
			continue
		}
		clean[k] = v
	}
	l.Routes = clean
}

// current 取这一路的有效配置。
func (l *Langfuse) current() (url, pk, sk string) {
	if l.Store != nil {
		s := l.Store.Snapshot().Langfuse
		return s.URL, s.PublicKey, s.SecretKey
	}
	return l.URL, l.PublicKey, l.SecretKey
}

// cred 选这一批该用的凭证：来源命中路由就用路由，否则回落到全局。
func (l *Langfuse) cred(source string) (url, pk, sk string) {
	key := strings.ToLower(strings.TrimSpace(source))
	l.mu.Lock()
	c, ok := l.Routes[key]
	l.mu.Unlock()
	if ok {
		u := c.URL
		if u == "" {
			u, _, _ = l.current()
		}
		return u, c.PublicKey, c.SecretKey
	}
	return l.current()
}

func (l *Langfuse) hit(source string) {
	key := strings.ToLower(strings.TrimSpace(source))
	l.mu.Lock()
	c, ok := l.perSrc[key]
	if !ok {
		c = &atomic.Int64{}
		l.perSrc[key] = c
	}
	l.mu.Unlock()
	c.Add(1)
}

// Detail 返回面板需要的本路统计。
func (l *Langfuse) Detail() map[string]any {
	url, pk, sk := l.current()
	// 地址里可能带 project 路径，面板只显示到端点，便于核对但不出密钥。
	out := map[string]any{"enabled": url != "" && pk != "" && sk != "", "url": url}

	l.mu.Lock()
	names := make([]string, 0, len(l.Routes))
	for k := range l.Routes {
		names = append(names, k)
	}
	sort.Strings(names)
	routes := make([]map[string]any, 0, len(names))
	for _, k := range names {
		item := map[string]any{"source": k}
		if u := l.Routes[k].URL; u != "" {
			item["url"] = u
		}
		if c, ok := l.perSrc[k]; ok {
			item["ok"] = c.Load()
		} else {
			item["ok"] = int64(0)
		}
		routes = append(routes, item)
	}
	l.mu.Unlock()

	if len(routes) > 0 {
		out["routes"] = routes
		out["routed_sources"] = len(routes)
	}
	return out
}

// Name 返回下游名，用于日志与 /health。
func (l *Langfuse) Name() string { return "langfuse" }

// Export 把一批原始字节投递出去。
func (l *Langfuse) Export(ctx context.Context, j *route.Job) error {
	url, pk, sk := l.cred(j.Source)
	if url == "" || pk == "" || sk == "" {
		return route.ErrSkip
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(j.Body))
	if err != nil {
		return fmt.Errorf("构造请求失败: %w", err)
	}

	ct := j.ContentType
	if ct == "" {
		ct = "application/x-protobuf"
	}
	req.Header.Set("Content-Type", ct)
	req.Header.Set("x-langfuse-ingestion-version", "4")
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString(
		[]byte(pk+":"+sk)))

	resp, err := l.Client.Do(req)
	if err != nil {
		return fmt.Errorf("请求 Langfuse 失败: %w", err)
	}
	defer resp.Body.Close()
	// 必须读干净，否则连接无法复用。
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8<<10))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Langfuse 返回 %d", resp.StatusCode)
	}
	l.hit(j.Source)
	return nil
}
