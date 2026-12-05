package route

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// errorExporter 按文件 id 返回预设错误，用来模拟单条毒丸与下游整体故障。
type errorExporter struct {
	errs map[string]error
}

func (e *errorExporter) Name() string { return "spooltest" }

func (e *errorExporter) Export(ctx context.Context, j *Job) error {
	if err, ok := e.errs[j.ID]; ok {
		return err
	}
	return nil
}

func newSpoolFixture(t *testing.T, ex *errorExporter) (*spoolQueue, *lane) {
	t.Helper()
	dir := t.TempDir()
	q := newSpoolQueue(dir, "spooltest", 0, time.Hour, quietLogger())
	if q == nil {
		t.Fatal("spool 初始化失败")
	}
	l := &lane{name: "spooltest", exporter: ex, timeout: time.Second}
	return q, l
}

func writeJob(t *testing.T, q *spoolQueue, id string) {
	t.Helper()
	q.write(&Job{ID: id, ReceivedAt: time.Now(), Body: []byte("payload-" + id)})
}

func liveJobs(t *testing.T, q *spoolQueue) []string {
	t.Helper()
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".job") {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestIsPoison(t *testing.T) {
	cases := []struct {
		msg  string
		want bool
	}{
		{"OpenViking 返回 400: bad request", true},
		{"OpenViking 返回 404: not found", true},
		{"OpenViking 返回 413: too large", true},
		{"OpenViking 返回 415: unsupported", true},
		{"OpenViking 返回 422: invalid", true},
		{"解码 OTLP 失败: unexpected EOF", true},
		{"构造写入体失败: json", true},
		{"OpenViking 返回 401: unauthorized", false},
		{"OpenViking 返回 403: forbidden", false},
		{"OpenViking 返回 409: path_busy", false},
		{"OpenViking 返回 500: internal", false},
		{"请求 OpenViking 失败: connection refused", false},
	}
	for _, c := range cases {
		if got := isPoison(errors.New(c.msg)); got != c.want {
			t.Errorf("isPoison(%q) = %v, want %v", c.msg, got, c.want)
		}
	}
}

// 单条 400 毒丸：连续 5 轮后应进 dead/，且不能挡住后面正常文件。
func TestDrainQuarantinesPoisonAndKeepsGoing(t *testing.T) {
	ex := &errorExporter{errs: map[string]error{
		"poison": errors.New("OpenViking 返回 400: bad"),
	}}
	q, l := newSpoolFixture(t, ex)

	writeJob(t, q, "poison")
	time.Sleep(10 * time.Millisecond)
	writeJob(t, q, "healthy")

	// 第 1 轮：毒丸累计 1 次后继续，healthy 应被投递并删除
	q.drain(nil, l)
	if jobs := liveJobs(t, q); len(jobs) != 1 || !strings.Contains(jobs[0], "poison") {
		t.Fatalf("第 1 轮后应只剩 poison，实际 %v", jobs)
	}

	// 继续到阈值
	for i := 1; i < maxPoisonFails; i++ {
		q.drain(nil, l)
	}
	if jobs := liveJobs(t, q); len(jobs) != 0 {
		t.Fatalf("毒丸应已移出主队列，仍剩 %v", jobs)
	}
	dead, err := os.ReadDir(filepath.Join(q.dir, "dead"))
	if err != nil || len(dead) != 1 {
		t.Fatalf("dead 目录应有 1 个文件，实际 %v err=%v", dead, err)
	}
	if q.stat().Dead != 1 {
		t.Fatalf("Dead 统计应为 1，实际 %d", q.stat().Dead)
	}
}

// 下游整体 500：不累计毒丸、不隔离，积压原样保留。
func TestDrainKeepsBacklogOnDownstreamError(t *testing.T) {
	ex := &errorExporter{errs: map[string]error{
		"a": errors.New("OpenViking 返回 500: internal"),
	}}
	q, l := newSpoolFixture(t, ex)
	writeJob(t, q, "a")

	for i := 0; i < maxPoisonFails+2; i++ {
		q.drain(nil, l)
	}
	if jobs := liveJobs(t, q); len(jobs) != 1 {
		t.Fatalf("下游故障时积压应原样保留，实际 %v", jobs)
	}
	if _, err := os.Stat(filepath.Join(q.dir, "dead")); err == nil {
		t.Fatal("下游故障不应产生隔离文件")
	}
	if len(q.fails) != 0 {
		t.Fatalf("非毒丸不应累计失败计数，实际 %v", q.fails)
	}
}

// 单轮补投上限：60 条积压，一轮只走 50 条。
func TestDrainRateLimit(t *testing.T) {
	ex := &errorExporter{errs: map[string]error{}}
	q, l := newSpoolFixture(t, ex)

	total := maxDrainPerRound + 10
	for i := 0; i < total; i++ {
		writeJob(t, q, fmt.Sprintf("j%03d", i))
	}
	q.drain(nil, l)

	if left := len(liveJobs(t, q)); left != total-maxDrainPerRound {
		t.Fatalf("剩余 %d，期望 %d", left, total-maxDrainPerRound)
	}
}
