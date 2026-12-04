// Package ingest 接收 OTLP/HTTP 与通用 JSON 负载。
//
// 接收语义（design.md §4）：
//
//	方法不是 POST        → 405
//	Content-Type 不认识  → 415（仅 OTLP 入口）
//	解包失败             → 400（调用方的错，可以告知）
//	解包成功             → 立即 200，之后的事与调用方无关
//	队列满               → 200 + 落盘/计数（丢弃不反压）
package ingest

import (
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"
	"time"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/adrianandroid/lattice/shuttle/internal/arrivals"
	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/usage"
)

// Handler 处理 /v1/traces。
type Handler struct {
	Router   *route.Router
	Counters *metrics.Counters
	Arrivals *arrivals.Ring
	// Usage 为 nil 时不统计（例如只跑采集不跑用量）。
	Usage   *usage.Store
	MaxBody int64
	Log     *slog.Logger
}

const (
	ctProto  = "application/x-protobuf"
	ctProto2 = "application/protobuf"
	ctJSON   = "application/json"
)

// ServeHTTP 实现 http.Handler。
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "只接受 POST", http.StatusMethodNotAllowed)
		return
	}

	ct, ok := normalizeContentType(r.Header.Get("Content-Type"))
	if !ok {
		http.Error(w, "Content-Type 只接受 protobuf 或 JSON", http.StatusUnsupportedMediaType)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.MaxBody))
	if err != nil {
		h.Counters.DecodedFailed.Add(1)
		http.Error(w, "读取请求体失败或超出上限", http.StatusBadRequest)
		return
	}

	// 解包：既要判断是不是能读懂的 OTLP，也顺手取用量事实（开销为一次遍历属性）。
	req, err := decode(body, ct)
	if err != nil {
		h.Counters.DecodedFailed.Add(1)
		h.Log.Debug("解包失败", "err", err, "type", ct, "bytes", len(body))
		http.Error(w, "无法解析 OTLP 负载", http.StatusBadRequest)
		return
	}

	h.Counters.Received.Add(1)
	h.Counters.ReceivedBytes.Add(int64(len(body)))

	// 用量统计：从同一份解码结果里取渠道/模型/token/额度，入队后立即返回。
	if h.Usage != nil {
		for _, rec := range usage.Extract(req, time.Now()) {
			h.Usage.Record(rec)
		}
	}

	// 到达流水：一批一条。写入是定长环形内的一次拷贝，纳秒级，
	// 不分配、不 IO、不丢样，对上游 p50 无可见影响（见 openspec 010）。
	if h.Arrivals != nil {
		h.Arrivals.Push(time.Now().UnixMilli(), int64(len(body)), int64(h.Router.Depth()),
			arrivals.PreviewOf(body, arrivals.PreviewMax))
	}

	// 深拷贝一份给后台：r.Body 的缓冲会被复用，不能直接传引用。
	payload := make([]byte, len(body))
	copy(payload, body)

	h.Router.Enqueue(&route.Job{
		ID:          route.NewID(),
		Kind:        "otel.trace",
		Source:      SourceOf(r, "new-api"),
		Path:        r.URL.Path,
		Body:        payload,
		ContentType: r.Header.Get("Content-Type"),
		ReceivedAt:  time.Now(),
	})

	// 无论入队成功与否都返回 200：催调用方重发只会让情况更糟。
	w.WriteHeader(http.StatusOK)
}

// Generic 处理 /ingest/{source}：任何 JSON、任何来源都收。
//
// 这是「万能入口」：接新服务时不需要为它写适配器，POST 过来就进管线。
type Generic struct {
	Router   *route.Router
	Counters *metrics.Counters
	MaxBody  int64
	Log      *slog.Logger
}

// ServeHTTP 实现 http.Handler。
func (g *Generic) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "只接受 POST", http.StatusMethodNotAllowed)
		return
	}
	source := strings.Trim(strings.TrimPrefix(r.URL.Path, "/ingest/"), "/")
	if source == "" || strings.Contains(source, "/") {
		http.Error(w, "来源名不合法", http.StatusNotFound)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.MaxBody))
	if err != nil {
		http.Error(w, "读取请求体失败或超出上限", http.StatusBadRequest)
		return
	}
	if len(body) == 0 {
		http.Error(w, "空请求体", http.StatusBadRequest)
		return
	}

	g.Counters.Received.Add(1)
	g.Counters.ReceivedBytes.Add(int64(len(body)))

	payload := make([]byte, len(body))
	copy(payload, body)

	g.Router.Enqueue(&route.Job{
		ID:          route.NewID(),
		Kind:        "json." + source,
		Source:      source,
		Path:        r.URL.Path,
		Body:        payload,
		ContentType: r.Header.Get("Content-Type"),
		ReceivedAt:  time.Now(),
	})
	w.WriteHeader(http.StatusOK)
}

// SourceOf 取来源：优先 X-Shuttle-Source，其次用入口的默认值。
func SourceOf(r *http.Request, def string) string {
	if s := strings.TrimSpace(r.Header.Get("X-Shuttle-Source")); s != "" {
		return s
	}
	if s := strings.Trim(strings.TrimPrefix(r.URL.Path, "/ingest/"), "/"); s != "" && !strings.Contains(s, "/") {
		return s
	}
	return def
}

func normalizeContentType(raw string) (string, bool) {
	if raw == "" {
		return "", false
	}
	mt, _, err := mime.ParseMediaType(raw)
	if err != nil {
		if strings.Contains(raw, ctProto) || strings.Contains(raw, ctProto2) {
			return ctProto, true
		}
		return "", false
	}
	switch mt {
	case ctProto, ctProto2:
		return ctProto, true
	case ctJSON:
		return ctJSON, true
	default:
		return "", false
	}
}

func decode(body []byte, ct string) (*collectortrace.ExportTraceServiceRequest, error) {
	if len(body) == 0 {
		return nil, errors.New("空请求体")
	}
	req := &collectortrace.ExportTraceServiceRequest{}
	if ct == ctJSON {
		if err := protojson.Unmarshal(body, req); err != nil {
			return nil, err
		}
		return req, nil
	}
	if err := proto.Unmarshal(body, req); err != nil {
		return nil, err
	}
	return req, nil
}
