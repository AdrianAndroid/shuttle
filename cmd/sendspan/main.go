// Command sendspan 发一个最小的 OTLP/HTTP span，用于手工验证。
//
//	go run ./cmd/sendspan -addr http://127.0.0.1:8099/v1/traces
package main

import (
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func main() {
	addr := flag.String("addr", "http://127.0.0.1:8099/v1/traces", "OTLP/HTTP 端点")
	sessionID := flag.String("session", "demo-session-1", "session.id 属性")
	model := flag.String("model", "ark-code-latest", "gen_ai 模型名")
	flag.Parse()

	now := uint64(time.Now().UnixNano())
	req := &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resource.Resource{Attributes: []*common.KeyValue{
				{Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "lattice-shuttle-selftest"}}},
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &common.InstrumentationScope{Name: "shuttle.sendspan"},
				Spans: []*tracepb.Span{{
					TraceId:           randBytes(16),
					SpanId:            randBytes(8),
					Name:              "chat " + *model,
					Kind:              tracepb.Span_SPAN_KIND_CLIENT,
					StartTimeUnixNano: now,
					EndTimeUnixNano:   now + uint64(120*time.Millisecond),
					Attributes: []*common.KeyValue{
						{Key: "session.id", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: *sessionID}}},
						{Key: "gen_ai.request.model", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: *model}}},
						{Key: "gen_ai.usage.input_tokens", Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: 12}}},
						{Key: "gen_ai.usage.output_tokens", Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: 34}}},
					},
					Status: &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
				}},
			}},
		}},
	}

	body, err := proto.Marshal(req)
	if err != nil {
		fmt.Fprintln(os.Stderr, "编码失败:", err)
		os.Exit(1)
	}

	resp, err := http.Post(*addr, "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		fmt.Fprintln(os.Stderr, "发送失败:", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	fmt.Printf("POST %s -> %d (%d bytes)\n", *addr, resp.StatusCode, len(body))
	if resp.StatusCode >= 300 {
		os.Exit(1)
	}
}

func randBytes(n int) []byte {
	b := make([]byte, n)
	seed := uint64(time.Now().UnixNano())
	for i := range b {
		seed = seed*6364136223846793005 + 1442695040888963407
		b[i] = byte(seed >> 33)
	}
	if b[0] == 0 {
		b[0] = 1
	}
	return b
}
