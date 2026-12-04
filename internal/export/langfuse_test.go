package export

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/route"
)

// 头部契约：三个头必须逐字正确，body 必须逐字节一致。
func TestLangfuseHeaderAndBodyContract(t *testing.T) {
	var gotAuth, gotVersion, gotCT string
	var gotBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotVersion = r.Header.Get("x-langfuse-ingestion-version")
		gotCT = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	raw := []byte{0x0a, 0x02, 0x08, 0x01, 0xff, 0x00, 0x7f}
	lf := NewLangfuse(srv.URL, "pk-lf-test", "sk-lf-test", 2*time.Second)
	err := lf.Export(context.Background(), &route.Job{
		Body:        raw,
		ContentType: "application/x-protobuf",
	})
	if err != nil {
		t.Fatalf("导出失败: %v", err)
	}

	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("pk-lf-test:sk-lf-test"))
	if gotAuth != wantAuth {
		t.Fatalf("Authorization=%q, want %q", gotAuth, wantAuth)
	}
	if gotVersion != "4" {
		t.Fatalf("x-langfuse-ingestion-version=%q, want 4", gotVersion)
	}
	if gotCT != "application/x-protobuf" {
		t.Fatalf("Content-Type=%q", gotCT)
	}
	if string(gotBody) != string(raw) {
		t.Fatalf("body 被改动: %v != %v", gotBody, raw)
	}
}

func TestLangfuseNon2xxIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	lf := NewLangfuse(srv.URL, "pk", "sk", time.Second)
	if err := lf.Export(context.Background(), &route.Job{Body: []byte{1}}); err == nil {
		t.Fatal("期望错误，得到 nil")
	}
}

func TestLangfuseTimeoutIsBounded(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	lf := NewLangfuse(srv.URL, "pk", "sk", 50*time.Millisecond)
	start := time.Now()
	err := lf.Export(context.Background(), &route.Job{Body: []byte{1}})
	if err == nil {
		t.Fatal("期望超时错误，得到 nil")
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("超时未生效，耗时 %v", elapsed)
	}
}
