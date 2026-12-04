// Package export 实现各路下游的导出。
package export

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/settings"
)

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
	Client    *http.Client
	// Store 非空时每次导出读原子快照，面板改地址后立即生效。
	Store *settings.Store
}

// NewLangfuse 构造导出器。timeout 作用于单次请求。
func NewLangfuse(url, publicKey, secretKey string, timeout time.Duration) *Langfuse {
	return &Langfuse{
		URL:       url,
		PublicKey: publicKey,
		SecretKey: secretKey,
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

// current 取这一路的有效配置。
func (l *Langfuse) current() (url, pk, sk string) {
	if l.Store != nil {
		s := l.Store.Snapshot().Langfuse
		return s.URL, s.PublicKey, s.SecretKey
	}
	return l.URL, l.PublicKey, l.SecretKey
}

// Detail 返回面板需要的本路统计。
func (l *Langfuse) Detail() map[string]any {
	url, pk, sk := l.current()
	// 地址里可能带 project 路径，面板只显示到端点，便于核对但不出密钥。
	return map[string]any{"enabled": url != "" && pk != "" && sk != "", "url": url}
}

// Name 返回下游名，用于日志与 /health。
func (l *Langfuse) Name() string { return "langfuse" }

// Export 把一批原始字节投递出去。
func (l *Langfuse) Export(ctx context.Context, j *route.Job) error {
	url, pk, sk := l.current()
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
	return nil
}
