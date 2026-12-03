package usage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Syncer 从 new-api 的导出接口回补日志，补齐实时埋点可能漏掉的请求。
//
// 边界：只在手动点击或每日定时触发；失败不改动已写入的数据。
type Syncer struct {
	BaseURL string // 例如 https://newapi.zhaojian.xin
	Token   string
	Store   *Store
	Log     *slog.Logger
	Client  *http.Client

	mu       sync.Mutex
	running  atomic.Bool
	fetched  atomic.Int64
	added    atomic.Int64
	lastAt   atomic.Int64
	lastFrom atomic.Int64
	lastTo   atomic.Int64
	earliest atomic.Int64
	lastErr  atomic.Value // string
}

// SyncStatus 是同步器的对外状态。
type SyncStatus struct {
	Configured   bool   `json:"configured"`
	Running      bool   `json:"running"`
	LastAt       int64  `json:"last_at"`
	LastFrom     int64  `json:"last_from"`
	LastTo       int64  `json:"last_to"`
	Fetched      int64  `json:"fetched"`
	Added        int64  `json:"added"`
	Earliest     int64  `json:"earliest"`
	LastError    string `json:"last_error,omitempty"`
	SourceURL    string `json:"source_url,omitempty"`
	StoreWritten int64  `json:"store_written"`
	StoreDropped int64  `json:"store_dropped"`
}

// Status 返回当前状态。
func (s *Syncer) Status() SyncStatus {
	st := SyncStatus{
		Configured: s.BaseURL != "" && s.Token != "",
		Running:    s.running.Load(),
		LastAt:     s.lastAt.Load(),
		LastFrom:   s.lastFrom.Load(),
		LastTo:     s.lastTo.Load(),
		Fetched:    s.fetched.Load(),
		Added:      s.added.Load(),
		Earliest:   s.earliest.Load(),
		SourceURL:  s.BaseURL,
	}
	if v, ok := s.lastErr.Load().(string); ok {
		st.LastError = v
	}
	if s.Store != nil {
		ws := s.Store.Stats()
		st.StoreWritten = ws.Written
		st.StoreDropped = ws.Dropped
	}
	return st
}

// ExportRow 是导出接口的单行。
type exportRow struct {
	ID               int    `json:"id"`
	RequestID        string `json:"request_id"`
	CreatedAt        int64  `json:"created_at"`
	ChannelID        int    `json:"channel_id"`
	ChannelName      string `json:"channel_name"`
	ModelName        string `json:"model_name"`
	PromptTokens     int    `json:"prompt_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	Quota            int    `json:"quota"`
	IsStream         bool   `json:"is_stream"`
	UseTime          int    `json:"use_time"`
}

type exportResp struct {
	Success  bool        `json:"success"`
	Rows     []exportRow `json:"rows"`
	Next     int64       `json:"next"`
	Earliest int64       `json:"earliest"`
	Message  string      `json:"message"`
}

// Run 同步 [from, to]。并发调用会直接返回错误，不排队。
func (s *Syncer) Run(ctx context.Context, from, to int64) error {
	if s.BaseURL == "" || s.Token == "" {
		return errors.New("未配置同步地址或令牌")
	}
	if !s.running.CompareAndSwap(false, true) {
		return errors.New("同步正在进行中")
	}
	defer s.running.Store(false)

	s.mu.Lock()
	defer s.mu.Unlock()

	if to <= 0 {
		to = time.Now().Unix()
	}
	s.fetched.Store(0)
	s.added.Store(0)
	s.lastErr.Store("")

	cursor := int64(0)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		resp, err := s.fetch(ctx, from, to, cursor)
		if err != nil {
			s.lastErr.Store(err.Error())
			return err
		}
		if !resp.Success {
			err := fmt.Errorf("导出接口返回失败: %s", resp.Message)
			s.lastErr.Store(err.Error())
			return err
		}
		if resp.Earliest > 0 {
			s.earliest.Store(resp.Earliest)
		}
		for _, row := range resp.Rows {
			s.fetched.Add(1)
			s.Store.Record(Record{
				T:   row.CreatedAt,
				Rid: row.RequestID,
				Ch:  row.ChannelID,
				Chn: row.ChannelName,
				M:   row.ModelName,
				PT:  row.PromptTokens,
				CT:  row.CompletionTokens,
				Q:   row.Quota,
				ST:  row.IsStream,
				MS:  row.UseTime * 1000,
				OK:  true,
				Src: "sync",
			})
			s.added.Add(1)
		}
		if resp.Next <= 0 || len(resp.Rows) == 0 {
			break
		}
		cursor = resp.Next
	}

	s.lastAt.Store(time.Now().Unix())
	s.lastFrom.Store(from)
	s.lastTo.Store(to)
	return nil
}

func (s *Syncer) fetch(ctx context.Context, from, to, cursor int64) (*exportResp, error) {
	u, err := url.Parse(s.BaseURL)
	if err != nil {
		return nil, err
	}
	u.Path = "/api/lattice/usage/export"
	q := u.Query()
	q.Set("from", strconv.FormatInt(from, 10))
	q.Set("to", strconv.FormatInt(to, 10))
	q.Set("cursor", strconv.FormatInt(cursor, 10))
	q.Set("limit", "500")
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.Token)

	client := s.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("导出接口状态码 %d: %s", resp.StatusCode, trim(body))
	}
	var out exportResp
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("导出接口返回不是合法 JSON: %w", err)
	}
	return &out, nil
}

func trim(b []byte) string {
	if len(b) > 200 {
		b = b[:200]
	}
	return string(b)
}
