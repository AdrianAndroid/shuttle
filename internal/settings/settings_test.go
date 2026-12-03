package settings

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/adrianandroid/lattice/shuttle/internal/config"
)

func testDef() config.Config {
	return config.Config{
		OpenVikingURL:     "http://192.168.2.2:1933",
		OpenVikingKey:     "env-key",
		OpenVikingPrefix:  "viking://resources/lattice/traces",
		OpenVikingMode:    "vectors_only",
		LangfuseURL:       "https://langfuse.example/api/public/otel/v1/traces",
		LangfusePublicKey: "pk-env",
		LangfuseSecretKey: "sk-env",
	}
}

func newStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := New(testDef(), dir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, dir
}

// 没配过就该回落环境变量；锁定规则永远在。
func TestDefaultsFallback(t *testing.T) {
	s, _ := newStore(t)
	snap := s.Snapshot()
	if snap.OpenViking.URL != "http://192.168.2.2:1933" {
		t.Fatalf("url 未回落默认值: %q", snap.OpenViking.URL)
	}
	if got := strings.Join(snap.OpenViking.Exclude, ","); got != "embed,embedding" {
		t.Fatalf("锁定规则不对: %q", got)
	}
	if !snap.Langfuse.Enabled() {
		t.Fatal("Langfuse 应视为已启用")
	}
}

// 保存后立即热生效，并且重启（重新 New）还能读到。
func TestSavePersistsAndHotReloads(t *testing.T) {
	s, dir := newStore(t)
	newURL := "http://127.0.0.1:9999"
	if err := s.SaveOpenViking(OpenVikingPatch{URL: &newURL, Actor: "test"}); err != nil {
		t.Fatalf("保存失败: %v", err)
	}
	if got := s.Snapshot().OpenViking.URL; got != newURL {
		t.Fatalf("热生效失败: %q", got)
	}

	s2, err := New(testDef(), dir)
	if err != nil {
		t.Fatalf("重新加载失败: %v", err)
	}
	if got := s2.Snapshot().OpenViking.URL; got != newURL {
		t.Fatalf("持久化失败: %q", got)
	}
	// 密钥沿用环境变量，不能被写丢。
	if s2.Snapshot().OpenViking.APIKey != "env-key" {
		t.Fatal("未改的密钥被清空了")
	}
	// 文件必须是 0600。
	st, err := os.Stat(filepath.Join(dir, "settings.json"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := st.Mode().Perm(); perm != 0o600 {
		t.Fatalf("权限 %o，应为 600", perm)
	}
}

// 追加规则与锁定规则去重、小写。
func TestExcludeRulesNormalized(t *testing.T) {
	s, _ := newStore(t)
	if err := s.SaveOpenViking(OpenVikingPatch{
		Exclude: []string{" BGE-M3 ", "embed", "bge-m3", ""},
	}); err != nil {
		t.Fatalf("保存失败: %v", err)
	}
	got := s.Snapshot().OpenViking.Exclude
	want := []string{"embed", "embedding", "bge-m3"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("规则=%v, want %v", got, want)
	}
	if _, hit := MatchExclude("BAAI/bge-m3", got); !hit {
		t.Fatal("bge-m3 应命中")
	}
	if _, hit := MatchExclude("ark-code-latest", got); hit {
		t.Fatal("普通模型不该命中")
	}
}

// 显式清空地址等于停用这一路，允许；但不允许「有地址没密钥」。
func TestValidateRejectsHalfConfigured(t *testing.T) {
	s, _ := newStore(t)
	badPrefix := "s3://x"
	badMode := "whatever"
	badURL := "ftp://x"

	cases := []struct {
		name string
		p    OpenVikingPatch
	}{

		{"前缀协议", OpenVikingPatch{Prefix: &badPrefix}},
		{"模式", OpenVikingPatch{Mode: &badMode}},
		{"地址协议", OpenVikingPatch{URL: &badURL}},
	}
	for _, c := range cases {
		if err := s.SaveOpenViking(c.p); err == nil {
			t.Fatalf("%s 应被拒绝", c.name)
		}
	}
}

// 环境变量里本来没有密钥时，只填地址必须被拒。
func TestValidateRequiresKeyWhenNoEnv(t *testing.T) {
	def := testDef()
	def.OpenVikingKey = ""
	s, err := New(def, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	u := "http://127.0.0.1:1933"
	if err := s.SaveOpenViking(OpenVikingPatch{URL: &u}); err == nil {
		t.Fatal("有地址无密钥应被拒绝")
	}
}

// 审计里绝不能出现密钥明文。
func TestAuditMasksSecrets(t *testing.T) {
	s, _ := newStore(t)
	pk := "pk-super-secret"
	if err := s.SaveLangfuse(LangfusePatch{PublicKey: &pk, Actor: "tester"}); err != nil {
		t.Fatalf("保存失败: %v", err)
	}
	entries := s.Audit(10)
	if len(entries) == 0 {
		t.Fatal("没有审计记录")
	}
	raw := ""
	for _, e := range entries {
		raw += strings.Join(e.Fields, ",") + e.Note + e.Actor
	}
	if strings.Contains(raw, pk) {
		t.Fatal("审计记录泄漏了密钥明文")
	}
	if !strings.Contains(raw, "public_key") {
		t.Fatal("审计应记录 public_key 字段变更")
	}
}

// 写令牌：校验、轮换、落盘。
func TestWriteToken(t *testing.T) {
	s, dir := newStore(t)
	tok := s.WriteToken()
	if len(tok) < 32 {
		t.Fatalf("令牌太短: %q", tok)
	}
	if !s.CheckWriteToken(tok) || s.CheckWriteToken("nope") {
		t.Fatal("令牌校验不对")
	}
	nt, err := s.RotateWriteToken()
	if err != nil {
		t.Fatal(err)
	}
	if nt == tok || !s.CheckWriteToken(nt) || s.CheckWriteToken(tok) {
		t.Fatal("轮换后旧令牌应失效")
	}
	s2, _ := New(testDef(), dir)
	if s2.WriteToken() != nt {
		t.Fatal("令牌没有持久化")
	}
}

// 探针必须只读：用 GET 打 health，不带写请求。
func TestProbeIsReadOnly(t *testing.T) {
	var methods []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method+" "+r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	res := ProbeOpenViking(context.Background(), srv.URL)
	if !res.OK {
		t.Fatalf("探活应成功: %+v", res)
	}
	for _, m := range methods {
		if !strings.HasPrefix(m, http.MethodGet) {
			t.Fatalf("探针发出了非只读请求: %s", m)
		}
	}
}

// 恢复默认要真的回到环境变量。
func TestResetGoesBackToEnv(t *testing.T) {
	s, _ := newStore(t)
	u := "http://127.0.0.1:1"
	if err := s.SaveOpenViking(OpenVikingPatch{URL: &u}); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetOpenViking("test"); err != nil {
		t.Fatal(err)
	}
	if got := s.Snapshot().OpenViking.URL; got != testDef().OpenVikingURL {
		t.Fatalf("恢复默认失败: %q", got)
	}
}
