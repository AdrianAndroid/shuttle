// OpenViking 导出：把同一条 OTLP span 落成一份 OpenViking 资源。
//
// 与 Langfuse 的差别：Langfuse 收原始字节（它自己会解 OTLP），
// OpenViking 没有 OTLP 入口，只接受「一条资源 = 一份文本」，
// 所以这一路必须解码、必须自己组织内容。
//
// 三条边界与 Langfuse 一致：
//   - 独立超时，不继承请求生命周期；
//   - 不重试，失败只计数与限速告警；
//   - 单条 span 写失败不影响同批其它 span，也不影响其它下游。
package export

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/settings"
)

// OpenViking 把 OTLP 里的每条 span 写成 OpenViking 的一份资源。
//
// 配置来源有两种：Store 非空时每次导出读一次原子快照（面板改完立即生效）；
// Store 为空时用结构体字段（测试与一次性工具用）。
type OpenViking struct {
	// BaseURL 形如 http://192.168.2.2:1933，不带路径。
	BaseURL string
	// APIKey 是 OpenViking 的用户/管理员 key（root key 不能访问数据接口）。
	APIKey string
	// Prefix 是资源根，形如 viking://resources/lattice/traces。
	Prefix string
	// Mode 是 processing_mode：vectors_only 便宜且确定，semantic_and_vectors 会再过一遍模型。
	Mode string
	// Wait 为 true 时同步等 OpenViking 处理完（不建议，会拖住 worker）。
	Wait   bool
	Client *http.Client
	// Store 非空时优先于上面的静态字段。
	Store *settings.Store

	excluded       atomic.Int64
	writes         atomic.Int64
	statMu         sync.Mutex
	excludedModels map[string]int64
	suspectModels  map[string]int64
	writeTimes     []int64 // 最近 2 分钟的写入秒级时间戳，用于回路自检
}

// NewOpenViking 构造导出器。timeout 作用于单条 span 的写入。
func NewOpenViking(baseURL, apiKey, prefix, mode string, wait bool, timeout time.Duration) *OpenViking {
	if mode == "" {
		mode = "vectors_only"
	}
	return &OpenViking{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		Prefix:  strings.TrimRight(prefix, "/"),
		Mode:    mode,
		Wait:    wait,
		Client: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		excludedModels: map[string]int64{},
		suspectModels:  map[string]int64{},
	}
}

// ovConfig 是一次导出的有效配置。
type ovConfig struct {
	url, key, prefix, mode string
	wait                   bool
	rules                  []string
}

func (o *OpenViking) current() ovConfig {
	if o.Store != nil {
		s := o.Store.Snapshot().OpenViking
		return ovConfig{
			url: s.URL, key: s.APIKey, prefix: s.Prefix, mode: s.Mode,
			wait: s.Wait, rules: s.Exclude,
		}
	}
	return ovConfig{
		url: o.BaseURL, key: o.APIKey, prefix: o.Prefix, mode: o.Mode,
		wait: o.Wait, rules: settings.LockedExclude,
	}
}

// Name 返回下游名，用于日志与 /health。
func (o *OpenViking) Name() string { return "openviking" }

// spanInfo 是这一路真正用得到的字段，与 OTLP 结构解耦。
type spanInfo struct {
	Service    string
	TraceID    string
	SpanID     string
	Name       string
	Start      time.Time
	End        time.Time
	Attrs      map[string]string
	StatusCode string
	StatusMsg  string
}

// Export 解码一批 OTLP，逐条 span 写入。
func (o *OpenViking) Export(ctx context.Context, j *route.Job) error {
	cfg := o.current()
	if cfg.url == "" || cfg.key == "" {
		return route.ErrSkip
	}

	spans, err := decodeSpans(*j)
	if err != nil {
		return fmt.Errorf("解码 OTLP 失败: %w", err)
	}

	var firstErr error
	written := 0
	for _, sp := range spans {
		// 去掉自激回路：OpenViking 自己的文本嵌入也走 new-api，
		// 若把 embedding 调用也写成资源，就会「写一条 → 嵌一次 → 又一条」无限放大。
		//
		// 规则来自配置：embed / embedding 是锁定基线，可追加（bge-m3 这类
		// 名字里没有 embed 的向量模型只能靠追加挡住）。匹配只看模型名子串。
		model := sp.Attrs["gen_ai.request.model"]
		if rule, hit := settings.MatchExclude(model, cfg.rules); hit {
			o.noteExcluded(model)
			_ = rule
			continue
		}
		o.noteSuspect(sp, model, cfg.rules)
		written++
		if err := o.write(ctx, cfg, sp); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if written == 0 {
		if len(spans) == 0 {
			return nil
		}
		return route.ErrSkip
	}
	return firstErr
}

func (o *OpenViking) noteExcluded(model string) {
	o.excluded.Add(1)
	m := strings.TrimSpace(model)
	if m == "" {
		m = "(无模型名)"
	}
	o.statMu.Lock()
	o.excludedModels[m]++
	o.statMu.Unlock()
}

// noteSuspect 记录「名字不像向量模型、但用量特征像」的模型，
// 给面板一个「要不要把它加进排除」的线索。
// 判据保守：有 prompt token、没有 completion token，且没被规则挡住。
func (o *OpenViking) noteSuspect(sp spanInfo, model string, rules []string) {
	if model == "" {
		return
	}
	if sp.Attrs["gen_ai.usage.completion_tokens"] != "" {
		return
	}
	if sp.Attrs["gen_ai.usage.prompt_tokens"] == "" {
		return
	}
	if _, hit := settings.MatchExclude(model, rules); hit {
		return
	}
	o.statMu.Lock()
	o.suspectModels[model]++
	o.statMu.Unlock()
}

func (o *OpenViking) noteWrite() {
	o.writes.Add(1)
	now := time.Now().Unix()
	o.statMu.Lock()
	o.writeTimes = append(o.writeTimes, now)
	cut := now - 120
	i := 0
	for ; i < len(o.writeTimes) && o.writeTimes[i] < cut; i++ {
	}
	o.writeTimes = o.writeTimes[i:]
	o.statMu.Unlock()
}

// Detail 返回面板需要的本路统计。
func (o *OpenViking) Detail() map[string]any {
	o.statMu.Lock()
	ex := topModels(o.excludedModels, 5)
	sus := topModels(o.suspectModels, 5)
	cut := time.Now().Unix() - 60
	recent := 0
	for i := len(o.writeTimes) - 1; i >= 0; i-- {
		if o.writeTimes[i] < cut {
			break
		}
		recent++
	}
	o.statMu.Unlock()

	cfg := o.current()
	return map[string]any{
		"enabled":         cfg.url != "" && cfg.key != "",
		"url":             cfg.url,
		"prefix":          cfg.prefix,
		"mode":            cfg.mode,
		"excluded_total":  o.excluded.Load(),
		"writes_total":    o.writes.Load(),
		"writes_last_60s": recent,
		"excluded_models": ex,
		"suspect_models":  sus,
	}
}

func topModels(m map[string]int64, n int) []map[string]any {
	type kv struct {
		k string
		v int64
	}
	list := make([]kv, 0, len(m))
	for k, v := range m {
		list = append(list, kv{k, v})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].v != list[j].v {
			return list[i].v > list[j].v
		}
		return list[i].k < list[j].k
	})
	if len(list) > n {
		list = list[:n]
	}
	out := make([]map[string]any, 0, len(list))
	for _, e := range list {
		out = append(out, map[string]any{"model": e.k, "count": e.v})
	}
	return out
}

// write 对可重试冲突（409 path_busy / 429 / 5xx）做有限退避重试。
// OpenViking 对同一 uri 有写锁，两路并发写同一资源必然 409，这是常态不是故障。
func (o *OpenViking) write(ctx context.Context, cfg ovConfig, sp spanInfo) error {
	backoff := []time.Duration{200 * time.Millisecond, 700 * time.Millisecond, 1500 * time.Millisecond}
	var err error
	for attempt := 0; ; attempt++ {
		var retryable bool
		err, retryable = o.writeOnce(ctx, cfg, sp)
		if err == nil || !retryable || attempt >= len(backoff) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff[attempt]):
		}
	}
}

func (o *OpenViking) writeOnce(ctx context.Context, cfg ovConfig, sp spanInfo) (error, bool) {
	body, err := json.Marshal(map[string]any{
		"uri":             cfg.prefix + "/" + resourcePath(sp),
		"content":         renderMarkdown(sp),
		"mode":            "replace",
		"processing_mode": cfg.mode,
		"wait":            cfg.wait,
		"tags":            []string{"lattice", "trace", sp.Service},
		"tag_mode":        "replace",
	})
	if err != nil {
		return fmt.Errorf("构造写入体失败: %w", err), false
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		cfg.url+"/api/v1/content/write", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("构造请求失败: %w", err), false
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+cfg.key)

	resp, err := o.Client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("请求 OpenViking 失败: %w", err), false
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryable := resp.StatusCode == 409 || resp.StatusCode == 429 || resp.StatusCode >= 500
		return fmt.Errorf("OpenViking 返回 %d: %s", resp.StatusCode, strings.TrimSpace(string(raw))), retryable
	}
	o.noteWrite()
	// 业务错误也是 200 包一层 status=error。
	var ack struct {
		Status string `json:"status"`
		Error  *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &ack); err == nil && ack.Status == "error" && ack.Error != nil {
		return fmt.Errorf("OpenViking 业务失败 %s: %s", ack.Error.Code, ack.Error.Message), ack.Error.Code == "CONFLICT"
	}
	return nil, false
}

// resourcePath 决定一份 span 落在哪个层级：按天分目录，文件名带 trace/span id。
func resourcePath(sp spanInfo) string {
	day := sp.Start.UTC().Format("2006-01-02")
	name := orDefault(sp.TraceID, "trace") + "-" + orDefault(sp.SpanID, "span")
	if sp.Name != "" {
		name += "-" + sanitize(sp.Name)
	}
	return day + "/" + name + ".md"
}

// renderMarkdown 是这一路的事实边界：只写元数据，不写 prompt/回答正文。
func renderMarkdown(sp spanInfo) string {
	keys := make([]string, 0, len(sp.Attrs))
	for k := range sp.Attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\n", orDefault(sp.Name, "trace"))
	fmt.Fprintf(&b, "- service: `%s`\n", orDefault(sp.Service, "unknown"))
	fmt.Fprintf(&b, "- trace_id: `%s`\n", sp.TraceID)
	fmt.Fprintf(&b, "- span_id: `%s`\n", sp.SpanID)
	fmt.Fprintf(&b, "- start: %s\n", sp.Start.UTC().Format(time.RFC3339Nano))
	fmt.Fprintf(&b, "- latency_ms: %d\n", sp.End.Sub(sp.Start).Milliseconds())
	fmt.Fprintf(&b, "- status: %s %s\n", orDefault(sp.StatusCode, "STATUS_CODE_UNSET"), sp.StatusMsg)

	b.WriteString("\n## attributes\n\n")
	for _, k := range keys {
		fmt.Fprintf(&b, "- `%s`: %s\n", k, sp.Attrs[k])
	}
	return b.String()
}

// decodeSpans 兼容两种输入：
//
//	JSON  —— OTLP/JSON 规范里 traceId/spanId 是十六进制字符串，
//	         而 protojson 会把 bytes 字段当 base64，两者冲突，只能手解；
//	proto —— 二进制，id 已经是字节。
func decodeSpans(j route.Job) ([]spanInfo, error) {
	if strings.Contains(j.ContentType, "json") {
		return decodeJSON(j.Body)
	}
	return decodeProto(j.Body)
}

// flexString 兼容 OTLP JSON 里既可能是数字也可能是字符串的枚举字段
// （status.code 在 OTLP JSON 中是数字 0/1/2，部分上游会写成字符串）。
type flexString string

func (f *flexString) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		*f = ""
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = flexString(s)
		return nil
	}
	*f = flexString(string(b))
	return nil
}

// statusText 把 OTLP 枚举值转成人可读的状态名。
func statusText(v flexString) string {
	switch string(v) {
	case "0":
		return "STATUS_CODE_UNSET"
	case "1":
		return "STATUS_CODE_OK"
	case "2":
		return "STATUS_CODE_ERROR"
	}
	return string(v)
}

type jsonOTLP struct {
	ResourceSpans []struct {
		Resource struct {
			Attributes []jsonAttr `json:"attributes"`
		} `json:"resource"`
		ScopeSpans []struct {
			Spans []struct {
				TraceID           string     `json:"traceId"`
				SpanID            string     `json:"spanId"`
				Name              string     `json:"name"`
				StartTimeUnixNano string     `json:"startTimeUnixNano"`
				EndTimeUnixNano   string     `json:"endTimeUnixNano"`
				Attributes        []jsonAttr `json:"attributes"`
				Status            struct {
					Code    flexString `json:"code"`
					Message string     `json:"message"`
				} `json:"status"`
			} `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

type jsonAttr struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

func decodeJSON(body []byte) ([]spanInfo, error) {
	var payload jsonOTLP
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	var out []spanInfo
	for _, rs := range payload.ResourceSpans {
		svc := attrValue(findAttr(rs.Resource.Attributes, "service.name"))
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				if sp.TraceID == "" && sp.SpanID == "" {
					continue
				}
				attrs := make(map[string]string, len(sp.Attributes))
				for _, a := range sp.Attributes {
					if v := attrValue(a); v != "" {
						attrs[a.Key] = v
					}
				}
				out = append(out, spanInfo{
					Service:    svc,
					TraceID:    sp.TraceID,
					SpanID:     sp.SpanID,
					Name:       sp.Name,
					Start:      unixNano(sp.StartTimeUnixNano),
					End:        unixNano(sp.EndTimeUnixNano),
					Attrs:      attrs,
					StatusCode: statusText(sp.Status.Code),
					StatusMsg:  sp.Status.Message,
				})
			}
		}
	}
	return out, nil
}

// attrValue 取 AnyValue 里非零的那个分支；数组/嵌套结构一律忽略。
func attrValue(a jsonAttr) string {
	if len(a.Value) == 0 {
		return ""
	}
	var v map[string]any
	if err := json.Unmarshal(a.Value, &v); err != nil {
		return ""
	}
	for _, k := range []string{"stringValue", "intValue", "doubleValue", "boolValue"} {
		raw, ok := v[k]
		if !ok {
			continue
		}
		switch x := raw.(type) {
		case string:
			return x
		case float64:
			return strconv.FormatFloat(x, 'f', -1, 64)
		case bool:
			return strconv.FormatBool(x)
		}
	}
	return ""
}

func findAttr(attrs []jsonAttr, key string) jsonAttr {
	for _, a := range attrs {
		if a.Key == key {
			return a
		}
	}
	return jsonAttr{}
}

func unixNano(s string) time.Time {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n <= 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

func decodeProto(body []byte) ([]spanInfo, error) {
	req := &collectortrace.ExportTraceServiceRequest{}
	if err := proto.Unmarshal(body, req); err != nil {
		return nil, err
	}
	var out []spanInfo
	for _, rs := range req.GetResourceSpans() {
		svc := ""
		for _, kv := range rs.GetResource().GetAttributes() {
			if kv.GetKey() == "service.name" {
				svc = kv.GetValue().GetStringValue()
			}
		}
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				attrs := make(map[string]string, len(sp.GetAttributes()))
				for _, kv := range sp.GetAttributes() {
					if v := protoValue(kv.GetValue()); v != "" {
						attrs[kv.GetKey()] = v
					}
				}
				out = append(out, spanInfo{
					Service:    svc,
					TraceID:    hex.EncodeToString(sp.GetTraceId()),
					SpanID:     hex.EncodeToString(sp.GetSpanId()),
					Name:       sp.GetName(),
					Start:      time.Unix(0, int64(sp.GetStartTimeUnixNano())),
					End:        time.Unix(0, int64(sp.GetEndTimeUnixNano())),
					Attrs:      attrs,
					StatusCode: sp.GetStatus().GetCode().String(),
					StatusMsg:  sp.GetStatus().GetMessage(),
				})
			}
		}
	}
	return out, nil
}

func protoValue(v interface {
	GetStringValue() string
	GetIntValue() int64
	GetDoubleValue() float64
	GetBoolValue() bool
}) string {
	switch {
	case v.GetStringValue() != "":
		return v.GetStringValue()
	case v.GetIntValue() != 0:
		return strconv.FormatInt(v.GetIntValue(), 10)
	case v.GetDoubleValue() != 0:
		return strconv.FormatFloat(v.GetDoubleValue(), 'f', -1, 64)
	case v.GetBoolValue():
		return "true"
	default:
		return ""
	}
}

func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		case r == ' ':
			return '-'
		default:
			return -1
		}
	}, s)
}

func orDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}
