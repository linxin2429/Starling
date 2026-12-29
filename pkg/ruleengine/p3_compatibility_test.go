package ruleengine

import (
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"testing"
	"time"
)

// 这些摘要来自 e84a4326 的 P3 运行时。往返自洽不能证明新旧副本使用相同的字节和决定。
func checkP3Bytes(t *testing.T, name string, data []byte, want string) {
	t.Helper()
	if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != want {
		t.Errorf("P3 %s 摘要发生变化，得到 %s，期望 %s", name, got, want)
	}
}

func checkP3Result(t *testing.T, name string, value any, want string) {
	t.Helper()
	data, err := json.Marshal(value, json.Deterministic(true), json.OmitZeroStructFields(true))
	if err != nil {
		t.Fatal(err)
	}
	checkP3Bytes(t, name, data, want)
}

func TestP3WindowCompatibility(t *testing.T) {
	p := holdTest(t, 10*time.Second, 5*time.Second, 20*time.Second)
	if p.Digest() != sha256.Sum256(p.Canonical()) {
		t.Fatal("P3 计划摘要与规范编码不符")
	}
	checkP3Bytes(t, "窗口计划", p.Canonical(),
		"c1b1374d42c9526118d8580522c6511b8dc0c2ab182f14ee11f74b6a7906624a")
	h := host(t, p)
	h.feed(0, 10)
	data, err := h.state.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	checkP3Bytes(t, "rstate/1", data, "7a78ec3cbca985216e3d5bd5faed54d330a0956d48e2790080970b181874b325")
	// host 在每次状态写入后从二进制检查点重建，再按原定时器代次继续。
	h.wake()
	raised := h.wake()
	if len(raised.Actions) != 1 || raised.Actions[0].Signal != "RAISE" ||
		!raised.Actions[0].EventTime.Equal(wall(10_000)) {
		t.Fatal(raised.Actions)
	}
	checkP3Result(t, "窗口恢复决定", raised,
		"4ed90ba2d19b238ee336d787a86ef2a62fbb09f1a91f9efdf2a99250b4775226")
	checkP3Result(t, "冷柜试跑", runSimulation(t, compileTest(t, fridge()), coldInputs(false)),
		"64bf6a95881efdb810c13471ca843757d266fd9a88fff36b72f177bab28af5a0")
}

func TestP3CursorCompatibility(t *testing.T) {
	p := compileTest(t, pairGraph("ALL_SUCCESS"))
	checkP3Bytes(t, "汇合计划", p.Canonical(),
		"1a275ec3a5e1f3ec142e73d0558816ac0d1df70cc1bb21f625bda71f593dcc55")
	start := stepOnce(t, p, manual(), Frame{})
	if len(start.Actions) != 2 || start.Cursor == nil {
		t.Fatal(start.Outcome, start.Actions)
	}
	checkP3Result(t, "分支动作", start.Actions,
		"5d6a6d880de9fb38ad10f1d328cccfc430aabc181730e07707bd480c3c1a0245")
	const right = "fan/beta/right"
	wait := resume(t, p, start.Cursor, right, "ACCEPTED", 100, 1)
	if wait.Cursor == nil || len(wait.Actions) != 0 {
		t.Fatal(wait.Outcome, wait.Actions)
	}
	data, err := wait.Cursor.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	checkP3Bytes(t, "rcursor/1", data, "ce8fb15a411af581fcb0c8a3d6c4eaac5ab7d17808cac2e113cc9c5376efc235")
	// resume 在每次回执前从二进制游标恢复。右路已受理，仍须等成功回执。
	left := resume(t, p, wait.Cursor, "fan/alpha/left", "ACCEPTED", 200, 1)
	if left.Cursor == nil || len(left.Actions) != 0 {
		t.Fatal(left.Outcome, left.Actions)
	}
	final := resume(t, p, left.Cursor, right, "SUCCEEDED", 300, 2)
	if len(final.Actions) != 1 || final.Actions[0].Path != "final" {
		t.Fatal(final.Outcome, final.Actions)
	}
	checkP3Result(t, "游标恢复决定", final,
		"3dd8f540cf84b99bab2e177a7aaaad90a4897809bbdf33dda78b504dae3248f0")
}
