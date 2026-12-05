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

// ModelRoute 按模型名把整批流量送到独立项目。
//
// 一个来源里可能混着 chat 和 embedding：同一批只判断模型维度，
// 避免了「按来源分」分不开 embedding 的问题。
type ModelRoute struct {
	Match string // 小写子串，命中 span 名或 gen_ai.request.model
	Cred  LangfuseCred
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
	// ModelRoutes 按模型名覆盖凭证，优先级高于 Routes。
	ModelRoutes []ModelRoute
	Client      *http.Client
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

// SetModelRoutes 设置按模型名的项目路由，规则按顺序匹配，先命中先用。
func (l *Langfuse) SetModelRoutes(routes []ModelRoute) {
	clean := make([]ModelRoute, 0, len(routes))
	for _, r := range routes {
		r.Match = strings.ToLower(strings.TrimSpace(r.Match))
		if r.Match == "" || r.Cred.PublicKey == "" || r.Cred.SecretKey == "" {
			continue
		}
		clean = append(clean, r)
	}
	l.mu.Lock()
	l.ModelRoutes = clean
	l.mu.Unlock()
}

// current 取这一路的有效配置。
func (l *Langfuse) current() (url, pk, sk string) {
	if l.Store != nil {
		s := l.Store.Snapshot().Langfuse
		return s.URL, s.PublicKey, s.SecretKey
	}
	return l.URL, l.PublicKey, l.SecretKey
}

// effRoutes 取当前生效的路由：面板配置优先，未配置时用启动参数（env）。
func (l *Langfuse) effRoutes() (map[string]LangfuseCred, []ModelRoute) {
	routes, models := l.Routes, l.ModelRoutes
	if l.Store != nil {
		snap := l.Store.Snapshot().Langfuse
		if len(snap.Routes) > 0 {
			m := make(map[string]LangfuseCred, len(snap.Routes))
			for _, r := range snap.Routes {
				m[strings.ToLower(r.Source)] = LangfuseCred{URL: r.URL, PublicKey: r.PublicKey, SecretKey: r.SecretKey}
			}
			routes = m
		}
		if len(snap.ModelRoutes) > 0 {
			mr := make([]ModelRoute, 0, len(snap.ModelRoutes))
			for _, r := range snap.ModelRoutes {
				mr = append(mr, ModelRoute{Match: r.Match, Cred: LangfuseCred{URL: r.URL, PublicKey: r.PublicKey, SecretKey: r.SecretKey}})
			}
			models = mr
		}
	}
	return routes, models
}

// cred 选这一批该用的凭证：来源命中路由就用路由，否则回落到全局。
func (l *Langfuse) cred(source string) (url, pk, sk string) {
	key := strings.ToLower(strings.TrimSpace(source))
	routes, _ := l.effRoutes()
	c, ok := routes[key]
	if ok {
		u := c.URL
		if u == "" {
			u, _, _ = l.current()
		}
		return u, c.PublicKey, c.SecretKey
	}
	return l.current()
}

// modelCred 判断这一批是不是该走模型路由。
//
// 先用字节子串做便宜预筛，只有可能命中才解析 OTLP；批内模型不一致时
// 不做拆分，回落到来源/全局路由，避免一个请求被劈成两半。
func (l *Langfuse) modelCred(j *route.Job) (LangfuseCred, string, bool) {
	_, routes := l.effRoutes()
	if len(routes) == 0 {
		return LangfuseCred{}, "", false
	}
	low := bytes.ToLower(j.Body)
	hitAny := false
	for _, r := range routes {
		if bytes.Contains(low, []byte(r.Match)) {
			hitAny = true
			break
		}
	}
	if !hitAny {
		return LangfuseCred{}, "", false
	}
	spans, err := decodeSpans(*j)
	if err != nil || len(spans) == 0 {
		return LangfuseCred{}, "", false
	}
	var picked *ModelRoute
	for _, sp := range spans {
		hay := strings.ToLower(sp.Name + " " + sp.Attrs["gen_ai.request.model"])
		var cur *ModelRoute
		for i := range routes {
			if strings.Contains(hay, routes[i].Match) {
				cur = &routes[i]
				break
			}
		}
		if cur == nil {
			return LangfuseCred{}, "", false
		}
		if picked == nil {
			picked = cur
		} else if picked.Match != cur.Match {
			return LangfuseCred{}, "", false
		}
	}
	return picked.Cred, picked.Match, true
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

	effRoutes, effModels := l.effRoutes()
	l.mu.Lock()
	names := make([]string, 0, len(effRoutes))
	for k := range effRoutes {
		names = append(names, k)
	}
	sort.Strings(names)
	routes := make([]map[string]any, 0, len(names))
	for _, k := range names {
		item := map[string]any{"source": k}
		if u := effRoutes[k].URL; u != "" {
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

	l.mu.Lock()
	models := make([]map[string]any, 0, len(effModels))
	for _, r := range effModels {
		item := map[string]any{"match": r.Match}
		if c, ok := l.perSrc["model:"+r.Match]; ok {
			item["ok"] = c.Load()
		} else {
			item["ok"] = int64(0)
		}
		models = append(models, item)
	}
	l.mu.Unlock()
	if len(models) > 0 {
		out["model_routes"] = models
	}
	return out
}

// Name 返回下游名，用于日志与 /health。
func (l *Langfuse) Name() string { return "langfuse" }

// Export 把一批原始字节投递出去。
func (l *Langfuse) Export(ctx context.Context, j *route.Job) error {
	url, pk, sk := l.cred(j.Source)
	bucket := j.Source
	if c, match, ok := l.modelCred(j); ok {
		u := c.URL
		if u == "" {
			u, _, _ = l.current()
		}
		url, pk, sk = u, c.PublicKey, c.SecretKey
		bucket = "model:" + match
	}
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
	l.hit(bucket)
	return nil
}
