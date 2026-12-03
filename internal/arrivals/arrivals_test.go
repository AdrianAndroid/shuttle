package arrivals

import (
	"strings"
	"testing"
)

func TestEmpty(t *testing.T) {
	r := New(4)
	got, filled := r.Snapshot()
	if len(got) != 0 || filled != 0 {
		t.Fatalf("空缓冲应无数据，得到 len=%d filled=%d", len(got), filled)
	}
}

func TestOrderAfterWrap(t *testing.T) {
	r := New(3)
	for i := int64(1); i <= 5; i++ {
		r.Push(i*1000, i*10, i, "")
	}
	got, filled := r.Snapshot()
	if filled != 3 || len(got) != 3 {
		t.Fatalf("应填满 3 条，得到 filled=%d len=%d", filled, len(got))
	}
	// 5 条进 3 容量：保留最后 3 条（t=3000/4000/5000），顺序为最老到最新。
	want := []int64{3000, 4000, 5000}
	for i, w := range want {
		if got[i].T != w {
			t.Fatalf("第 %d 条时间应为 %d，得到 %d（整体 %+v）", i, w, got[i].T, got)
		}
	}
	if got[2].Bytes != 50 || got[2].Queue != 5 {
		t.Fatalf("字段错位：%+v", got[2])
	}
}

func TestNotWrappedKeepsOrder(t *testing.T) {
	r := New(10)
	r.Push(1, 11, 1, "a")
	r.Push(2, 22, 2, "b")
	got, filled := r.Snapshot()
	if filled != 2 {
		t.Fatalf("filled 应为 2，得到 %d", filled)
	}
	if got[0].T != 1 || got[1].T != 2 {
		t.Fatalf("未溢出时应保持时间正序：%+v", got)
	}
}

func TestCapacityClamp(t *testing.T) {
	if New(0).Capacity() != DefaultCapacity {
		t.Fatal("capacity<=0 应回落默认值")
	}
	if New(-5).Capacity() != DefaultCapacity {
		t.Fatal("负容量应回落默认值")
	}
}

func TestSnapshotIsCopy(t *testing.T) {
	r := New(4)
	r.Push(1, 1, 0, "x")
	got, _ := r.Snapshot()
	got[0].Bytes = 999
	again, _ := r.Snapshot()
	if again[0].Bytes != 1 {
		t.Fatal("Snapshot 必须返回副本，不能暴露内部数组")
	}
}

func TestPreviewPlainText(t *testing.T) {
	got := PreviewOf([]byte(`{"model":"ark-code-latest"}`), 40)
	if got != `{"model":"ark-code-latest"}` {
		t.Fatalf("JSON 应原样保留，得到 %q", got)
	}
}

func TestPreviewBinarySplitsRuns(t *testing.T) {
	// 模拟 protobuf：可打印串被控制字符隔开
	body := []byte("\x0a\x0fchat ark-code-latest\x00\x01\x12\x08demo-sid")
	got := PreviewOf(body, 80)
	if !strings.Contains(got, "chat ark-code-latest") || !strings.Contains(got, "demo-sid") {
		t.Fatalf("应提取出可读段，得到 %q", got)
	}
	if strings.ContainsRune(got, 0) {
		t.Fatalf("不应残留控制字符：%q", got)
	}
}

func TestPreviewTruncates(t *testing.T) {
	body := []byte(strings.Repeat("z", 500))
	got := PreviewOf(body, 40)
	rs := []rune(got)
	if len(rs) != 41 || rs[40] != '…' {
		t.Fatalf("应截断到 40 字符 + 省略号，得到 %d 个字符：%q", len(rs), got)
	}
}

func TestPreviewEmpty(t *testing.T) {
	if got := PreviewOf([]byte{}, 80); got != "" {
		t.Fatalf("空 body 应返回空串，得到 %q", got)
	}
}
