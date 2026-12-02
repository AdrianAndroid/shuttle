package health

import "testing"

func TestTwoConsecutiveResultsFlipState(t *testing.T) {
	tr := New(2)
	if tr.State() != Unknown {
		t.Fatalf("初始应为 unknown，得到 %s", tr.State())
	}

	tr.Success()
	if tr.State() != Unknown {
		t.Fatalf("单次成功后仍应为 unknown（防抖），得到 %s", tr.State())
	}
	tr.Success()
	if tr.State() != Alive {
		t.Fatalf("连续两次成功后应为 alive，得到 %s", tr.State())
	}

	tr.Failure()
	if tr.State() != Alive {
		t.Fatalf("单次失败不应改状态，得到 %s", tr.State())
	}
	tr.Failure()
	if tr.State() != Dead {
		t.Fatalf("连续两次失败后应为 dead，得到 %s", tr.State())
	}
}
