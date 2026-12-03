package usage

import (
	"io"
	"log/slog"
	"testing"
	"time"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

func sess(attr map[string]any) *collectortrace.ExportTraceServiceRequest {
	kvs := make([]*commonpb.KeyValue, 0, len(attr))
	for k, v := range attr {
		kv := &commonpb.KeyValue{Key: k}
		switch t := v.(type) {
		case string:
			kv.Value = &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: t}}
		case int:
			kv.Value = &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(t)}}
		case bool:
			kv.Value = &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: t}}
		}
		kvs = append(kvs, kv)
	}
	return &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{Attributes: kvs}},
			}},
		}},
	}
}

func TestExtractReadsLatticeAttrs(t *testing.T) {
	req := sess(map[string]any{
		"lattice.request_id":         "req-1",
		"lattice.channel_id":         1,
		"lattice.channel_name":       "火山 CodingPlan (Claude)",
		"gen_ai.request.model":       "ark-code-latest",
		"lattice.upstream_model":     "ark-code-latest",
		"gen_ai.usage.input_tokens":  1200,
		"gen_ai.usage.output_tokens": 800,
		"lattice.quota":              79000,
		"lattice.stream":             true,
		"lattice.latency_ms":         1300,
		"lattice.status_code":        200,
	})
	recs := Extract(req, time.Unix(1796302800, 0))
	if len(recs) != 1 {
		t.Fatalf("期望 1 条，拿到 %d", len(recs))
	}
	r := recs[0]
	if r.Rid != "req-1" || r.Ch != 1 || r.Q != 79000 || r.PT != 1200 || r.CT != 800 {
		t.Fatalf("字段不对: %+v", r)
	}
	if !r.OK || !r.ST || r.MS != 1300 {
		t.Fatalf("状态字段不对: %+v", r)
	}
	if r.Day() != "2026-12-03" {
		t.Fatalf("日切应按北京时间: %s", r.Day())
	}
}

func TestDedupeSameRequestID(t *testing.T) {
	s := testStore(t)
	ts := time.Unix(1796302800, 0).Unix()
	s.Record(Record{T: ts, Rid: "dup", Ch: 1, M: "m", Q: 10})
	s.Record(Record{T: ts, Rid: "dup", Ch: 1, M: "m", Q: 10})
	s.Record(Record{T: ts, Rid: "other", Ch: 1, M: "m", Q: 5})
	s.Close()

	recs, err := s.LoadDay("2026-12-03")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("重复 rid 应被合并，实际 %d 行", len(recs))
	}
	if s.Stats().Written != 2 {
		t.Fatalf("写入计数不对: %+v", s.Stats())
	}
}

func TestQueryAggregatesAndSplitsNonChat(t *testing.T) {
	s := testStore(t)
	ts := time.Unix(1796302800, 0).Unix()
	s.Record(Record{T: ts, Rid: "a", Ch: 1, Chn: "火山", M: "ark-code-latest", UM: "ark-code-latest", PT: 100, CT: 50, Q: 1000})
	s.Record(Record{T: ts, Rid: "b", Ch: 1, Chn: "火山", M: "ark-code-latest", PT: 200, CT: 0, Q: 500})
	s.Record(Record{T: ts, Rid: "c", Ch: 2, Chn: "火山", M: "doubao-embedding-vision", PT: 300, CT: 0, Q: 20})
	s.Close()

	res, err := s.Query(ts-3600, ts+3600)
	if err != nil {
		t.Fatal(err)
	}
	if res.Totals.Requests != 3 || res.Totals.Quota != 1520 {
		t.Fatalf("总量不对: %+v", res.Totals)
	}
	if len(res.ByChannel) != 2 {
		t.Fatalf("渠道应两条: %+v", res.ByChannel)
	}
	// embedding 不进 chat 模型排行，只进非 chat 视图
	for _, m := range res.ByModel {
		if m.Name == "doubao-embedding-vision" {
			t.Fatal("embedding 不应出现在 chat 模型排行")
		}
	}
	if len(res.NonChat) != 1 {
		t.Fatalf("非 chat 视图应有 1 条: %+v", res.NonChat)
	}
	// 缺 output 的那次单独计「未知」
	if res.Totals.UnknownOut != 2 {
		t.Fatalf("未知输出计数不对: %+v", res.Totals)
	}
}
