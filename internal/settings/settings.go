// Package settings 管理 shuttle 的运行期策略。
//
// 边界：
//   - 环境变量仍然管「部署事实」（端口、队列、超时），本包只覆盖
//     下游地址、密钥、OpenViking 写入参数与排除规则这类运行期策略；
//   - 文件是唯一真相，没写过的字段一律回落环境变量默认值；
//   - 读路径只有一次 atomic 指针加载，写路径串行加锁，绝不进热路径。
//
// 密钥是明文存储的（文件 0600）。这是权衡后的选择：地址能改而密钥不能改，
// 热切换就没有意义。代价是备份/打包必须排除本目录。
package settings

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/config"
)

// LockedExclude 是永远生效的排除基线，页面不可删。
var LockedExclude = []string{"embed", "embedding"}

// maxExcludeRules 限制追加规则条数，防止把规则表喂成内存炸弹。
const maxExcludeRules = 50

// OpenViking 是 OpenViking 这一路的有效配置。
type OpenViking struct {
	URL      string
	APIKey   string
	Prefix   string
	Mode     string
	Wait     bool
	Exclude  []string // 生效规则：锁定项在前，追加项在后
	Appended []string // 用户追加的规则（不含锁定项）
}

// Langfuse 是 Langfuse 这一路的有效配置。
type Langfuse struct {
	URL       string
	PublicKey string
	SecretKey string
	// Routes 按来源分项目，ModelRoutes 按模型名分项目，后者优先。
	Routes      []LangfuseRoute
	ModelRoutes []LangfuseModelRoute
}

// LangfuseRoute 是一条「来源 -> 独立项目」的规则。
type LangfuseRoute struct {
	Source    string
	URL       string
	PublicKey string
	SecretKey string
}

// LangfuseModelRoute 是一条「模型名子串 -> 独立项目」的规则。
type LangfuseModelRoute struct {
	Match     string
	URL       string
	PublicKey string
	SecretKey string
}

// Snapshot 是一次原子读到的全部运行期策略。
type Snapshot struct {
	OpenViking   OpenViking
	Langfuse     Langfuse
	Generation   int64
	OpenVikingAt time.Time
	LangfuseAt   time.Time
}

// Enabled 表示这一路是否具备投递条件。
func (o OpenViking) Enabled() bool { return o.URL != "" && o.APIKey != "" }

// Enabled 表示这一路是否具备投递条件。
func (l Langfuse) Enabled() bool {
	return l.URL != "" && l.PublicKey != "" && l.SecretKey != ""
}

// 文件结构。指针用于区分「没配过」与「配成空值」。
type fileOpenViking struct {
	URL      *string  `json:"url,omitempty"`
	APIKey   *string  `json:"api_key,omitempty"`
	Prefix   *string  `json:"prefix,omitempty"`
	Mode     *string  `json:"mode,omitempty"`
	Wait     *bool    `json:"wait,omitempty"`
	Exclude  []string `json:"exclude,omitempty"`
	UpdateAt string   `json:"updated_at,omitempty"`
}

type fileLangfuse struct {
	URL         *string `json:"url,omitempty"`
	PublicKey   *string `json:"public_key,omitempty"`
	SecretKey   *string `json:"secret_key,omitempty"`
	Routes      *string `json:"routes,omitempty"`
	ModelRoutes *string `json:"model_routes,omitempty"`
	UpdateAt    string  `json:"updated_at,omitempty"`
}

type fileModel struct {
	Version    int            `json:"version"`
	WriteToken string         `json:"write_token,omitempty"`
	OpenViking fileOpenViking `json:"openviking"`
	Langfuse   fileLangfuse   `json:"langfuse"`
	UpdateAt   string         `json:"updated_at,omitempty"`
}

// AuditEntry 是一次配置变更的留痕。密钥只记「已设置/已清空」，绝不记明文。
type AuditEntry struct {
	Time   string   `json:"time"`
	Actor  string   `json:"actor"`
	Target string   `json:"target"`
	Action string   `json:"action"`
	Fields []string `json:"fields"`
	Note   string   `json:"note,omitempty"`
}

// Store 持有配置快照与磁盘状态。
type Store struct {
	dir string
	def config.Config

	writeMu sync.Mutex // 串行化写盘
	rawMu   sync.RWMutex
	raw     fileModel

	cur atomic.Pointer[Snapshot]

	auditMu sync.Mutex
	audit   []AuditEntry

	// issued 是本次启动新生成的写令牌明文，只用于启动日志打印一次。
	issued string
}

// New 加载配置目录并构造 Store。目录不存在会创建；配置文件缺失视为全默认。
func New(def config.Config, dir string) (*Store, error) {
	if dir == "" {
		dir = "data"
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建配置目录失败: %w", err)
	}
	s := &Store{dir: dir, def: def}
	if err := s.load(); err != nil {
		return nil, err
	}
	if err := s.loadAudit(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) path() string      { return filepath.Join(s.dir, "settings.json") }
func (s *Store) auditPath() string { return filepath.Join(s.dir, "audit.jsonl") }

func (s *Store) load() error {
	raw, err := os.ReadFile(s.path())
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("读取 settings.json 失败: %w", err)
	}
	var m fileModel
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &m); err != nil {
			return fmt.Errorf("解析 settings.json 失败: %w", err)
		}
	}
	m.Version = 1
	if m.WriteToken == "" {
		tok, err := newToken()
		if err != nil {
			return err
		}
		m.WriteToken = tok
		s.issued = tok
		// 首次生成就落盘，避免重启后令牌变化导致页面上旧输入失效。
		if err := s.persist(m); err != nil {
			return err
		}
	}
	s.rawMu.Lock()
	s.raw = m
	s.rawMu.Unlock()
	s.publish(m)
	return nil
}

// Reload 重新读盘（SIGHUP 用）。解析失败保持旧快照。
func (s *Store) Reload() error {
	raw, err := os.ReadFile(s.path())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var m fileModel
	if err := json.Unmarshal(raw, &m); err != nil {
		return fmt.Errorf("解析 settings.json 失败: %w", err)
	}
	if m.WriteToken == "" {
		m.WriteToken = s.WriteToken()
	}
	m.Version = 1

	s.rawMu.Lock()
	s.raw = m
	s.rawMu.Unlock()
	s.publish(m)
	s.record(AuditEntry{
		Time: time.Now().Format(time.RFC3339), Actor: "sighup", Target: "all",
		Action: "reload", Fields: []string{"settings.json"},
	})
	return nil
}

func (s *Store) publish(m fileModel) {
	snap := Snapshot{
		OpenViking: OpenViking{
			URL:      pick(m.OpenViking.URL, s.def.OpenVikingURL),
			APIKey:   pick(m.OpenViking.APIKey, s.def.OpenVikingKey),
			Prefix:   strings.TrimRight(pick(m.OpenViking.Prefix, s.def.OpenVikingPrefix), "/"),
			Mode:     pick(m.OpenViking.Mode, s.def.OpenVikingMode),
			Wait:     pickBool(m.OpenViking.Wait, s.def.OpenVikingWait),
			Appended: normalizeRules(m.OpenViking.Exclude),
		},
		Langfuse: Langfuse{
			URL:         pick(m.Langfuse.URL, s.def.LangfuseURL),
			PublicKey:   pick(m.Langfuse.PublicKey, s.def.LangfusePublicKey),
			SecretKey:   pick(m.Langfuse.SecretKey, s.def.LangfuseSecretKey),
			Routes:      parseRoutes(pick(m.Langfuse.Routes, "")),
			ModelRoutes: parseModelRoutes(pick(m.Langfuse.ModelRoutes, "")),
		},
	}
	snap.OpenViking.Exclude = append(append([]string{}, LockedExclude...), snap.OpenViking.Appended...)
	if snap.OpenViking.Mode == "" {
		snap.OpenViking.Mode = "vectors_only"
	}
	snap.OpenVikingAt = parseTime(m.OpenViking.UpdateAt)
	snap.LangfuseAt = parseTime(m.Langfuse.UpdateAt)
	snap.Generation = time.Now().UnixNano()
	s.cur.Store(&snap)
}

// Snapshot 返回当前有效配置。热路径只调这一个方法。
func (s *Store) Snapshot() Snapshot {
	if p := s.cur.Load(); p != nil {
		return *p
	}
	return Snapshot{}
}

// NewlyIssued 返回本次启动新生成的令牌明文；没有新生成时为空。
// 只该在启动日志里打印一次，之后不再提供任何读明文的接口。
func (s *Store) NewlyIssued() string { return s.issued }

// WriteToken 返回当前写令牌（仅用于内部比较与首次打印）。
func (s *Store) WriteToken() string {
	s.rawMu.RLock()
	defer s.rawMu.RUnlock()
	return s.raw.WriteToken
}

// CheckWriteToken 常量时间比较写令牌。
func (s *Store) CheckWriteToken(tok string) bool {
	want := s.WriteToken()
	if len(want) == 0 || len(tok) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(want), []byte(tok)) == 1
}

// RotateWriteToken 生成新令牌，返回明文（只返回这一次，页面不再展示）。
func (s *Store) RotateWriteToken() (string, error) {
	tok, err := newToken()
	if err != nil {
		return "", err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.rawMu.Lock()
	m := s.raw
	m.WriteToken = tok
	s.rawMu.Unlock()

	if err := s.persist(m); err != nil {
		return "", err
	}
	s.rawMu.Lock()
	s.raw = m
	s.rawMu.Unlock()
	s.record(AuditEntry{
		Time: time.Now().Format(time.RFC3339), Actor: "panel", Target: "auth",
		Action: "rotate_write_token", Fields: []string{"write_token"},
	})
	return tok, nil
}

// OpenVikingPatch 是面板提交的一路配置。nil 表示该字段不动。
type OpenVikingPatch struct {
	URL     *string  `json:"url"`
	APIKey  *string  `json:"api_key"`
	Prefix  *string  `json:"prefix"`
	Mode    *string  `json:"mode"`
	Wait    *bool    `json:"wait"`
	Exclude []string `json:"exclude"`
	Actor   string   `json:"actor"`
	Note    string   `json:"note"`
	// Clear 为 true 时清空这一路的全部覆盖（恢复默认）。它比逐个传空串更准：
	// 空串只表示「回落默认」，无法清掉 bool 字段的覆盖。
	Clear bool `json:"clear"`
}

// LangfusePatch 同 OpenVikingPatch。
type LangfusePatch struct {
	URL         *string `json:"url"`
	PublicKey   *string `json:"public_key"`
	SecretKey   *string `json:"secret_key"`
	Routes      *string `json:"routes"`
	ModelRoutes *string `json:"model_routes"`
	Actor       string  `json:"actor"`
	Note        string  `json:"note"`
	Clear       bool    `json:"clear"`
}

// SaveOpenViking 校验并持久化 OpenViking 一路，成功后立即热生效。
func (s *Store) SaveOpenViking(p OpenVikingPatch) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	before := s.Snapshot()
	s.rawMu.Lock()
	m := s.raw
	if p.Clear {
		m.OpenViking = fileOpenViking{}
	}
	if p.URL != nil {
		m.OpenViking.URL = p.URL
	}
	if p.APIKey != nil {
		m.OpenViking.APIKey = p.APIKey
	}
	if p.Prefix != nil {
		m.OpenViking.Prefix = p.Prefix
	}
	if p.Mode != nil {
		m.OpenViking.Mode = p.Mode
	}
	if p.Wait != nil {
		m.OpenViking.Wait = p.Wait
	}
	if p.Exclude != nil {
		m.OpenViking.Exclude = p.Exclude
	}
	m.OpenViking.UpdateAt = time.Now().Format(time.RFC3339)
	m.UpdateAt = m.OpenViking.UpdateAt
	if err := s.validateLocked(m); err != nil {
		s.rawMu.Unlock()
		return err
	}
	s.rawMu.Unlock()

	if err := s.persist(m); err != nil {
		return err
	}
	s.rawMu.Lock()
	s.raw = m
	s.rawMu.Unlock()
	s.publish(m)

	after := s.Snapshot()
	s.record(AuditEntry{
		Time: time.Now().Format(time.RFC3339), Actor: actor(p.Actor), Target: "openviking",
		Action: "save", Fields: diffOpenViking(before.OpenViking, after.OpenViking), Note: p.Note,
	})
	return nil
}

// SaveLangfuse 校验并持久化 Langfuse 一路。
func (s *Store) SaveLangfuse(p LangfusePatch) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	before := s.Snapshot()
	s.rawMu.Lock()
	m := s.raw
	if p.Clear {
		m.Langfuse = fileLangfuse{}
	}
	if p.URL != nil {
		m.Langfuse.URL = p.URL
	}
	if p.PublicKey != nil {
		m.Langfuse.PublicKey = p.PublicKey
	}
	if p.SecretKey != nil {
		m.Langfuse.SecretKey = p.SecretKey
	}
	if p.Routes != nil {
		if _, err := ParseLangfuseRoutes(*p.Routes); err != nil {
			s.rawMu.Unlock()
			return err
		}
		v := *p.Routes
		m.Langfuse.Routes = &v
	}
	if p.ModelRoutes != nil {
		if _, err := ParseLangfuseModelRoutes(*p.ModelRoutes); err != nil {
			s.rawMu.Unlock()
			return err
		}
		v := *p.ModelRoutes
		m.Langfuse.ModelRoutes = &v
	}
	m.Langfuse.UpdateAt = time.Now().Format(time.RFC3339)
	m.UpdateAt = m.Langfuse.UpdateAt
	if err := s.validateLocked(m); err != nil {
		s.rawMu.Unlock()
		return err
	}
	s.rawMu.Unlock()

	if err := s.persist(m); err != nil {
		return err
	}
	s.rawMu.Lock()
	s.raw = m
	s.rawMu.Unlock()
	s.publish(m)

	after := s.Snapshot()
	s.record(AuditEntry{
		Time: time.Now().Format(time.RFC3339), Actor: actor(p.Actor), Target: "langfuse",
		Action: "save", Fields: diffLangfuse(before.Langfuse, after.Langfuse), Note: p.Note,
	})
	return nil
}

// ResetOpenViking 清掉这一路的全部覆盖，回落环境变量。
func (s *Store) ResetOpenViking(actorName string) error {
	return s.SaveOpenViking(OpenVikingPatch{Clear: true, Actor: actorName, Note: "恢复默认"})
}

// ResetLangfuse 清掉这一路的全部覆盖。
func (s *Store) ResetLangfuse(actorName string) error {
	return s.SaveLangfuse(LangfusePatch{Clear: true, Actor: actorName, Note: "恢复默认"})
}

// 校验只看合并后的有效值：允许存空 URL（等于停用这一路），
// 但不允许出现「URL 配了密钥没有」这种半截状态。
func (s *Store) validateLocked(m fileModel) error {
	if err := validateURL(pick(m.OpenViking.URL, s.def.OpenVikingURL)); err != nil {
		return fmt.Errorf("OpenViking 地址: %w", err)
	}
	if v := pick(m.OpenViking.Prefix, s.def.OpenVikingPrefix); v != "" && !strings.HasPrefix(v, "viking://") {
		return fmt.Errorf("资源前缀必须以 viking:// 开头，当前 %q", v)
	}
	switch mode := pick(m.OpenViking.Mode, s.def.OpenVikingMode); mode {
	case "", "vectors_only", "semantic_and_vectors":
	default:
		return fmt.Errorf("写入模式只能是 vectors_only 或 semantic_and_vectors，当前 %q", mode)
	}
	if u := pick(m.OpenViking.URL, s.def.OpenVikingURL); u != "" && pick(m.OpenViking.APIKey, s.def.OpenVikingKey) == "" {
		return fmt.Errorf("OpenViking 配了地址就必须配 API Key")
	}
	for _, r := range m.OpenViking.Exclude {
		if err := validateRule(r); err != nil {
			return err
		}
	}
	if len(m.OpenViking.Exclude) > maxExcludeRules {
		return fmt.Errorf("追加排除规则最多 %d 条", maxExcludeRules)
	}
	if err := validateURL(pick(m.Langfuse.URL, s.def.LangfuseURL)); err != nil {
		return fmt.Errorf("Langfuse 地址: %w", err)
	}
	pk := pick(m.Langfuse.PublicKey, s.def.LangfusePublicKey)
	sk := pick(m.Langfuse.SecretKey, s.def.LangfuseSecretKey)
	if (pk == "") != (sk == "") {
		return fmt.Errorf("Langfuse 公钥与密钥必须同时设置或同时留空")
	}
	return nil
}

func validateURL(raw string) error {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("不是合法 URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("只支持 http/https，当前 %q", u.Scheme)
	}
	if u.Host == "" {
		return fmt.Errorf("缺少主机名")
	}
	if u.User != nil {
		return fmt.Errorf("URL 不允许带用户名密码")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("URL 不允许带查询串或锚点")
	}
	return nil
}

// validateRule 只校验真正要生效的规则；空白项在 normalizeRules 里被丢掉，
// 这样页面上留一行空输入不会挡住保存。
func validateRule(r string) error {
	t := strings.TrimSpace(r)
	if t == "" {
		return nil
	}
	if len(t) > 64 {
		return fmt.Errorf("排除规则 %q 太长（上限 64 字符）", t)
	}
	for _, c := range t {
		if c < 0x20 || c == 0x7f {
			return fmt.Errorf("排除规则含控制字符")
		}
	}
	return nil
}

// View 是给面板看的快照，不含任何密钥明文。
type View struct {
	OpenViking OVView `json:"openviking"`
	Langfuse   LFView `json:"langfuse"`
}

// OVView 的密钥位只暴露「设没设」。
type OVView struct {
	URL        string          `json:"url"`
	Prefix     string          `json:"prefix"`
	Mode       string          `json:"mode"`
	Wait       bool            `json:"wait"`
	APIKeySet  bool            `json:"api_key_set"`
	Locked     []string        `json:"locked"`
	Exclude    []string        `json:"exclude"`
	Enabled    bool            `json:"enabled"`
	Overridden map[string]bool `json:"overridden"`
	UpdatedAt  string          `json:"updated_at,omitempty"`
}

// LFView 同上。
type LFView struct {
	Routes       string          `json:"routes"`
	ModelRoutes  string          `json:"model_routes"`
	URL          string          `json:"url"`
	PublicKeySet bool            `json:"public_key_set"`
	SecretKeySet bool            `json:"secret_key_set"`
	Enabled      bool            `json:"enabled"`
	Overridden   map[string]bool `json:"overridden"`
	UpdatedAt    string          `json:"updated_at,omitempty"`
}

// View 组装面板视图。
func (s *Store) View() View {
	snap := s.Snapshot()
	s.rawMu.RLock()
	m := s.raw
	s.rawMu.RUnlock()

	return View{
		OpenViking: OVView{
			URL:       snap.OpenViking.URL,
			Prefix:    snap.OpenViking.Prefix,
			Mode:      snap.OpenViking.Mode,
			Wait:      snap.OpenViking.Wait,
			APIKeySet: snap.OpenViking.APIKey != "",
			Locked:    append([]string{}, LockedExclude...),
			Exclude:   snap.OpenViking.Appended,
			Enabled:   snap.OpenViking.Enabled(),
			Overridden: map[string]bool{
				"url":     overridden(m.OpenViking.URL),
				"api_key": overridden(m.OpenViking.APIKey),
				"prefix":  overridden(m.OpenViking.Prefix),
				"mode":    overridden(m.OpenViking.Mode),
				"wait":    m.OpenViking.Wait != nil,
				"exclude": len(m.OpenViking.Exclude) > 0,
			},
			UpdatedAt: m.OpenViking.UpdateAt,
		},
		Langfuse: LFView{
			Routes:       strOr(m.Langfuse.Routes),
			ModelRoutes:  strOr(m.Langfuse.ModelRoutes),
			URL:          snap.Langfuse.URL,
			PublicKeySet: snap.Langfuse.PublicKey != "",
			SecretKeySet: snap.Langfuse.SecretKey != "",
			Enabled:      snap.Langfuse.Enabled(),
			Overridden: map[string]bool{
				"url":        overridden(m.Langfuse.URL),
				"public_key": overridden(m.Langfuse.PublicKey),
				"secret_key": overridden(m.Langfuse.SecretKey),
			},
			UpdatedAt: m.Langfuse.UpdateAt,
		},
	}
}

// MatchExclude 返回命中的规则；模型名与规则都按小写子串比较。
func MatchExclude(model string, rules []string) (string, bool) {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return "", false
	}
	for _, r := range rules {
		if r != "" && strings.Contains(m, r) {
			return r, true
		}
	}
	return "", false
}

// ProbeResult 是「测试连接」的结果。
type ProbeResult struct {
	OK      bool   `json:"ok"`
	URL     string `json:"url"`
	Status  int    `json:"status"`
	Message string `json:"message"`
}

// ProbeOpenViking 只做只读探活：健康检查，退化为首页 HEAD。
// 刻意不发写请求——上次探针在真实资源目录留下 86 条噪声。
func ProbeOpenViking(ctx context.Context, base string) ProbeResult {
	if base == "" {
		return ProbeResult{Message: "地址为空"}
	}
	base = strings.TrimRight(base, "/")
	for _, path := range []string{"/api/v1/health", "/health", "/"} {
		res := probe(ctx, base+path, "")
		if res.Status > 0 && res.Status != http.StatusNotFound {
			res.URL = base + path
			res.OK = res.Status < 400 || res.Status == http.StatusUnauthorized || res.Status == http.StatusForbidden
			if res.Status == http.StatusUnauthorized || res.Status == http.StatusForbidden {
				res.Message = fmt.Sprintf("%d：地址可达，鉴权未通过（检查 API Key）", res.Status)
			}
			return res
		}
	}
	return ProbeResult{URL: base, Message: "无法连接"}
}

// ProbeLangfuse 探 Langfuse 的 health 接口。
func ProbeLangfuse(ctx context.Context, rawURL string) ProbeResult {
	origin := originOf(rawURL)
	if origin == "" {
		return ProbeResult{Message: "地址为空"}
	}
	res := probe(ctx, origin+"/api/public/health", "")
	if res.Status == 0 {
		return ProbeResult{URL: origin, Message: res.Message}
	}
	res.OK = res.Status >= 200 && res.Status < 400
	res.URL = origin + "/api/public/health"
	return res
}

func probe(ctx context.Context, u, auth string) ProbeResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return ProbeResult{Message: err.Error()}
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return ProbeResult{Message: err.Error()}
	}
	defer resp.Body.Close()
	return ProbeResult{Status: resp.StatusCode, Message: http.StatusText(resp.StatusCode)}
}

func originOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// Audit 返回最近 n 条变更记录（新的在前）。
func (s *Store) Audit(n int) []AuditEntry {
	s.auditMu.Lock()
	defer s.auditMu.Unlock()
	if n <= 0 || n > len(s.audit) {
		n = len(s.audit)
	}
	out := make([]AuditEntry, 0, n)
	for i := len(s.audit) - 1; i >= 0 && len(out) < n; i-- {
		out = append(out, s.audit[i])
	}
	return out
}

func (s *Store) record(e AuditEntry) {
	s.auditMu.Lock()
	s.audit = append(s.audit, e)
	if len(s.audit) > 1000 {
		s.audit = s.audit[len(s.audit)-1000:]
	}
	s.auditMu.Unlock()

	f, err := os.OpenFile(s.auditPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	b, err := json.Marshal(e)
	if err != nil {
		return
	}
	_, _ = f.Write(append(b, '\n'))
}

func (s *Store) loadAudit() error {
	raw, err := os.ReadFile(s.auditPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) > 1000 {
		lines = lines[len(lines)-1000:]
	}
	for _, ln := range lines {
		if strings.TrimSpace(ln) == "" {
			continue
		}
		var e AuditEntry
		if json.Unmarshal([]byte(ln), &e) == nil {
			s.audit = append(s.audit, e)
		}
	}
	return nil
}

// persist 原子写：临时文件 + rename，权限 0600。
func (s *Store) persist(m fileModel) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return fmt.Errorf("写临时配置失败: %w", err)
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path()); err != nil {
		return fmt.Errorf("替换配置失败: %w", err)
	}
	return nil
}

// PermWarn 检查配置文件权限，供启动时告警。
func (s *Store) PermWarn() string {
	st, err := os.Stat(s.path())
	if err != nil {
		return ""
	}
	if st.Mode().Perm()&0o077 != 0 {
		return fmt.Sprintf("%s 权限为 %o，应为 600（含明文密钥）", s.path(), st.Mode().Perm())
	}
	return ""
}

func diffOpenViking(a, b OpenViking) []string {
	var out []string
	if a.URL != b.URL {
		out = append(out, "url")
	}
	if a.APIKey != b.APIKey {
		out = append(out, "api_key") // 只记字段名，不记值
	}
	if a.Prefix != b.Prefix {
		out = append(out, "prefix")
	}
	if a.Mode != b.Mode {
		out = append(out, "mode")
	}
	if a.Wait != b.Wait {
		out = append(out, "wait")
	}
	if strings.Join(a.Appended, ",") != strings.Join(b.Appended, ",") {
		out = append(out, "exclude")
	}
	if len(out) == 0 {
		out = append(out, "noop")
	}
	return out
}

func diffLangfuse(a, b Langfuse) []string {
	var out []string
	if a.URL != b.URL {
		out = append(out, "url")
	}
	if a.PublicKey != b.PublicKey {
		out = append(out, "public_key")
	}
	if a.SecretKey != b.SecretKey {
		out = append(out, "secret_key")
	}
	if len(out) == 0 {
		out = append(out, "noop")
	}
	return out
}

func normalizeRules(in []string) []string {
	seen := map[string]bool{}
	for _, r := range LockedExclude {
		seen[r] = true
	}
	var out []string
	for _, r := range in {
		t := strings.ToLower(strings.TrimSpace(r))
		if t == "" || seen[t] {
			continue
		}
		seen[t] = true
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// overridden 判断某个字段是否真的被页面覆盖过：空串等于回落默认。
func overridden(v *string) bool { return v != nil && *v != "" }

func pick(v *string, def string) string {
	if v == nil || *v == "" {
		return def
	}
	return *v
}

func pickBool(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

func actor(a string) string {
	if a == "" {
		return "panel"
	}
	if len(a) > 64 {
		return a[:64]
	}
	return a
}

func ptr(s string) *string { return &s }

func newToken() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("生成写令牌失败: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func strOr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func ruleItems(raw string) []string {
	repl := strings.NewReplacer("\n", ";", "\r", ";", "；", ";", "\t", " ")
	return strings.Split(repl.Replace(raw), ";")
}

// ParseLangfuseRoutes 解析「来源=pk:sk」列表，支持分号或换行分隔。
//
//	doubao=pk-lf-a:sk-lf-a
//	workbuddy=pk-lf-b:sk-lf-b
//
// 也可给单个来源指定端点：doubao=pk:sk|https://host/api/public/otel/v1/traces
func ParseLangfuseRoutes(raw string) ([]LangfuseRoute, error) {
	var out []LangfuseRoute
	for _, item := range ruleItems(raw) {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		name, cred, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("路由规则 %q 缺少等号：应为 source=pk:sk", item)
		}
		name = strings.ToLower(strings.TrimSpace(name))
		url, pk, sk, err := splitCred(cred)
		if err != nil {
			return nil, fmt.Errorf("路由规则 %q：%w", item, err)
		}
		out = append(out, LangfuseRoute{Source: name, URL: url, PublicKey: pk, SecretKey: sk})
	}
	return out, nil
}

// ParseLangfuseModelRoutes 解析「模型子串=pk:sk」列表，规则统一小写。
func ParseLangfuseModelRoutes(raw string) ([]LangfuseModelRoute, error) {
	var out []LangfuseModelRoute
	for _, item := range ruleItems(raw) {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		match, cred, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("模型规则 %q 缺少等号：应为 embedding=pk:sk", item)
		}
		match = strings.ToLower(strings.TrimSpace(match))
		url, pk, sk, err := splitCred(cred)
		if err != nil {
			return nil, fmt.Errorf("模型规则 %q：%w", item, err)
		}
		out = append(out, LangfuseModelRoute{Match: match, URL: url, PublicKey: pk, SecretKey: sk})
	}
	return out, nil
}

func splitCred(cred string) (url, pk, sk string, err error) {
	cred = strings.TrimSpace(cred)
	if u, rest, found := strings.Cut(cred, "|"); found {
		url = strings.TrimSpace(u)
		cred = strings.TrimSpace(rest)
	}
	pk, sk, ok := strings.Cut(cred, ":")
	if !ok || strings.TrimSpace(pk) == "" || strings.TrimSpace(sk) == "" {
		return "", "", "", fmt.Errorf("凭证应为 pk:sk")
	}
	return url, strings.TrimSpace(pk), strings.TrimSpace(sk), nil
}

func parseRoutes(raw string) []LangfuseRoute {
	v, err := ParseLangfuseRoutes(raw)
	if err != nil {
		return nil
	}
	return v
}

func parseModelRoutes(raw string) []LangfuseModelRoute {
	v, err := ParseLangfuseModelRoutes(raw)
	if err != nil {
		return nil
	}
	return v
}
