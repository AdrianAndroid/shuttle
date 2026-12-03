package usage

import (
	"time"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// Extract 从一批 OTLP span 里取出用量事实。
//
// 只读我们自己在 new-api 里发的属性（lattice.* 与 gen_ai.usage.*），
// 不碰正文、不猜字段；缺 request_id 的 span 直接跳过。
func Extract(req *collectortrace.ExportTraceServiceRequest, now time.Time) []Record {
	if req == nil {
		return nil
	}
	out := make([]Record, 0, 4)
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				attrs := attrMap(sp.GetAttributes())
				rid := str(attrs["lattice.request_id"])
				model := str(attrs["gen_ai.request.model"])
				if rid == "" && model == "" {
					continue
				}
				r := Record{
					T:   now.Unix(),
					Rid: rid,
					Ch:  int(num(attrs["lattice.channel_id"])),
					Chn: str(attrs["lattice.channel_name"]),
					M:   model,
					UM:  str(attrs["lattice.upstream_model"]),
					PT:  int(num(attrs["gen_ai.usage.input_tokens"])),
					CT:  int(num(attrs["gen_ai.usage.output_tokens"])),
					Q:   int(num(attrs["lattice.quota"])),
					ST:  boolean(attrs["lattice.stream"]),
					MS:  int(num(attrs["lattice.latency_ms"])),
					OK:  num(attrs["lattice.status_code"]) < 400,
					Src: "push",
				}
				out = append(out, r)
			}
		}
	}
	return out
}

func attrMap(kvs []*commonpb.KeyValue) map[string]*commonpb.AnyValue {
	m := make(map[string]*commonpb.AnyValue, len(kvs))
	for _, kv := range kvs {
		if kv == nil || kv.Key == "" {
			continue
		}
		m[kv.Key] = kv.Value
	}
	return m
}

func str(v *commonpb.AnyValue) string {
	if v == nil {
		return ""
	}
	return v.GetStringValue()
}

func num(v *commonpb.AnyValue) int64 {
	if v == nil {
		return 0
	}
	switch t := v.GetValue().(type) {
	case *commonpb.AnyValue_IntValue:
		return t.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return int64(t.DoubleValue)
	case *commonpb.AnyValue_StringValue:
		var n int64
		for _, c := range t.StringValue {
			if c < '0' || c > '9' {
				return 0
			}
			n = n*10 + int64(c-'0')
		}
		return n
	}
	return 0
}

func boolean(v *commonpb.AnyValue) bool {
	if v == nil {
		return false
	}
	return v.GetBoolValue()
}
