package export

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/config"
	"github.com/adrianandroid/lattice/shuttle/internal/route"
	"github.com/adrianandroid/lattice/shuttle/internal/settings"
)

const otlpJSON = `{"resourceSpans":[{"resource":{"attributes":[
 {"key":"service.name","value":{"stringValue":"new-api"}}]},
 "scopeSpans":[{"spans":[{
  "traceId":"0af7651916cd43dd8448eb211c80319c",
  "spanId":"b7ad6b7169203331",
  "name":"chat ark-code-latest",
  "startTimeUnixNano":"1796229070000000000",
  "endTimeUnixNano":"1796229071234000000",
  "attributes":[
   {"key":"gen_ai.request.model","value":{"stringValue":"ark-code-latest"}},
   {"key":"lattice.status_code","value":{"intValue":"200"}}],
  "status":{"code":"STATUS_CODE_OK"}}]}]}]}`

func TestOpenVikingWritesPerSpan(t *testing.T) {
	type captured struct {
		URI  string   `json:"uri"`
		Body string   `json:"content"`
		Auth string   `json:"-"`
		Mode string   `json:"processing_mode"`
		Tags []string `json:"tags"`
	}
	got := make(chan captured, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/content/write" {
			t.Errorf("路径不对: %s", r.URL.Path)
		}
		raw, _ := io.ReadAll(r.Body)
		var c captured
		_ = json.Unmarshal(raw, &c)
		c.Auth = r.Header.Get("Authorization")
		got <- c
		_, _ = w.Write([]byte(`{"status":"ok","result":{"uri":"x"}}`))
	}))
	defer srv.Close()

	o := NewOpenViking(srv.URL, "key-123", "viking://resources/lattice/traces", "vectors_only", false, 2*time.Second)
	err := o.Export(context.Background(), &route.Job{
		Body:        []byte(otlpJSON),
		ContentType: "application/json",
		ReceivedAt:  time.Now(),
	})
	if err != nil {
		t.Fatalf("Export 失败: %v", err)
	}

	c := <-got
	if c.Auth != "Bearer key-123" {
		t.Errorf("Authorization 不对: %q", c.Auth)
	}
	wantURI := "viking://resources/lattice/traces/2026-12-02/0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-chat-ark-code-latest.md"
	if c.URI != wantURI {
		t.Errorf("uri 不对\n got=%s\nwant=%s", c.URI, wantURI)
	}
	for _, want := range []string{"# chat ark-code-latest", "service: `new-api`", "`lattice.status_code`: 200", "latency_ms: 1234"} {
		if !strings.Contains(c.Body, want) {
			t.Errorf("正文缺 %q:\n%s", want, c.Body)
		}
	}
	if c.Mode != "vectors_only" {
		t.Errorf("processing_mode 不对: %q", c.Mode)
	}
	if len(c.Tags) == 0 || c.Tags[0] != "lattice" {
		t.Errorf("tags 不对: %v", c.Tags)
	}
}

func TestOpenVikingBusinessErrorFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"error","error":{"code":"PERMISSION_DENIED","message":"nope"}}`))
	}))
	defer srv.Close()

	o := NewOpenViking(srv.URL, "k", "viking://resources/x", "vectors_only", false, time.Second)
	err := o.Export(context.Background(), &route.Job{Body: []byte(otlpJSON), ContentType: "application/json"})
	if err == nil || !strings.Contains(err.Error(), "PERMISSION_DENIED") {
		t.Fatalf("期望业务错误被识别，实际: %v", err)
	}
}

func TestOpenVikingSkipsEmbeddingSpans(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		_, _ = w.Write([]byte(`{"status":"ok","result":{}}`))
	}))
	defer srv.Close()

	body := `{"resourceSpans":[{"resource":{"attributes":[
	 {"key":"service.name","value":{"stringValue":"new-api"}}]},
	 "scopeSpans":[{"spans":[{
	  "traceId":"aa","spanId":"bb","name":"chat doubao-embedding-vision-251215",
	  "startTimeUnixNano":"1796229070000000000","endTimeUnixNano":"1796229071000000000",
	  "attributes":[{"key":"gen_ai.request.model","value":{"stringValue":"doubao-embedding-vision-251215"}}]}]}]}]}`

	o := NewOpenViking(srv.URL, "k", "viking://resources/x", "vectors_only", false, time.Second)
	err := o.Export(context.Background(), &route.Job{Body: []byte(body), ContentType: "application/json"})
	if err != nil && err != route.ErrSkip {
		t.Fatalf("Export 失败: %v", err)
	}
	if err != route.ErrSkip {
		t.Fatalf("全被跳过时应返回 ErrSkip，实际: %v", err)
	}
	if hits != 0 {
		t.Fatalf("embedding span 不该写入，实际写了 %d 次", hits)
	}
}

// 追加规则要能挡住名字里不含 embed 的向量模型，并且计数可查。
func TestOpenVikingAppendedRuleAndStats(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		_, _ = w.Write([]byte(`{"status":"ok","result":{}}`))
	}))
	defer srv.Close()

	body := `{"resourceSpans":[{"resource":{"attributes":[
	 {"key":"service.name","value":{"stringValue":"new-api"}}]},
	 "scopeSpans":[{"spans":[
	  {"traceId":"c1","spanId":"s1","name":"embeddings",
	   "startTimeUnixNano":"1796229070000000000","endTimeUnixNano":"1796229071000000000",
	   "attributes":[
	    {"key":"gen_ai.request.model","value":{"stringValue":"BAAI/bge-m3"}},
	    {"key":"gen_ai.usage.prompt_tokens","value":{"intValue":"12"}}]},
	  {"traceId":"c2","spanId":"s2","name":"chat",
	   "startTimeUnixNano":"1796229070000000000","endTimeUnixNano":"1796229071000000000",
	   "attributes":[{"key":"gen_ai.request.model","value":{"stringValue":"ark-code-latest"}}]}]}]}]}`

	dir := t.TempDir()
	store, err := settings.New(config.Config{}, dir)
	if err != nil {
		t.Fatal(err)
	}
	u, k, p := srv.URL, "k", "viking://x"
	if err := store.SaveOpenViking(settings.OpenVikingPatch{
		URL: &u, APIKey: &k, Prefix: &p, Exclude: []string{"bge-m3"},
	}); err != nil {
		t.Fatal(err)
	}

	o := NewOpenViking("", "", "", "", false, time.Second)
	o.Store = store
	if err := o.Export(context.Background(), &route.Job{Body: []byte(body), ContentType: "application/json"}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if hits != 1 {
		t.Fatalf("应只写 1 条（bge-m3 被追加规则挡住），实际 %d", hits)
	}
	d := o.Detail()
	if d["excluded_total"].(int64) != 1 {
		t.Fatalf("排除计数不对: %v", d["excluded_total"])
	}
	if d["writes_total"].(int64) != 1 {
		t.Fatalf("写入计数不对: %v", d["writes_total"])
	}
}
