package ingest

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/adrianandroid/lattice/shuttle/internal/metrics"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
)

type noopExporter struct{}

func (noopExporter) Name() string { return "noop" }

func (noopExporter) Export(context.Context, *route.Job) error { return nil }

func newHandler(t *testing.T, queueSize, workers int) (*Handler, *metrics.Counters) {
	t.Helper()
	c := &metrics.Counters{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := route.New([]route.Exporter{noopExporter{}}, c, route.Options{
		QueueSize: queueSize,
		Workers:   func(string) int { return workers },
		Timeout:   time.Second,
		Grace:     time.Second,
		Log:       log,
	})
	return &Handler{Router: r, Counters: c, MaxBody: 1 << 20, Log: log}, c
}

func validBody(t *testing.T) []byte {
	t.Helper()
	req := &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{TraceId: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}}},
			}},
		}},
	}
	b, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestMethodNotAllowed(t *testing.T) {
	h, _ := newHandler(t, 8, 1)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/traces", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("got %d, want 405", w.Code)
	}
}

func TestUnsupportedMediaType(t *testing.T) {
	h, _ := newHandler(t, 8, 1)
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(validBody(t)))
	req.Header.Set("Content-Type", "text/plain")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("got %d, want 415", w.Code)
	}
}

func TestDecodeFailureIs400(t *testing.T) {
	h, c := newHandler(t, 8, 1)
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader([]byte("not-protobuf")))
	req.Header.Set("Content-Type", "application/x-protobuf")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", w.Code)
	}
	if c.DecodedFailed.Load() != 1 {
		t.Fatalf("decoded_failed=%d, want 1", c.DecodedFailed.Load())
	}
	if c.Received.Load() != 0 {
		t.Fatalf("received=%d, want 0", c.Received.Load())
	}
}

func TestValidPayloadIs200(t *testing.T) {
	h, c := newHandler(t, 8, 1)
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(validBody(t)))
	req.Header.Set("Content-Type", "application/x-protobuf")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", w.Code)
	}
	if c.Received.Load() != 1 {
		t.Fatalf("received=%d, want 1", c.Received.Load())
	}
}

// 队列满仍返 200：催调用方重发只会让情况更糟。
func TestQueueFullStillReturns200(t *testing.T) {
	h, c := newHandler(t, 1, 0) // 没有 worker，队列不会被消费
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(validBody(t)))
		req.Header.Set("Content-Type", "application/x-protobuf")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("第 %d 次: got %d, want 200", i, w.Code)
		}
	}
	if c.Dropped.Load() != 4 {
		t.Fatalf("dropped=%d, want 4", c.Dropped.Load())
	}
}

func TestOversizedBodyIs400(t *testing.T) {
	h, c := newHandler(t, 8, 1)
	h.MaxBody = 4
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(validBody(t)))
	req.Header.Set("Content-Type", "application/x-protobuf")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", w.Code)
	}
	if c.DecodedFailed.Load() != 1 {
		t.Fatalf("decoded_failed=%d, want 1", c.DecodedFailed.Load())
	}
}
