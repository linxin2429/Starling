package ruleengine

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// 独立拼装测试输入，覆盖摘要正确但载荷版本与头不一致的情况。
func versionedFixture(header string, body []byte) []byte {
	data := append([]byte(header), body...)
	sum := sha256.Sum256(data)
	return append(append([]byte(header), sum[:]...), body...)
}

func checkpointPlan(t *testing.T, d Definition) *Plan {
	t.Helper()
	d.FormatVersion = 2
	p, ds := CompileAdvanced(t.Context(), AdvancedRuleDefinition{
		Definition: d, RequiredCapabilities: []string{RuntimeV2},
	}, Schema{}, Capabilities{Managed: true}, Runtime{Advanced: true})
	if p == nil || len(ds) > 0 {
		t.Fatalf("编译高级图失败 %+v", ds)
	}
	return p
}

func TestCheckpointVersionPlanIsolation(t *testing.T) {
	if _, err := (&Plan{}).Step(t.Context(), Frame{}, Snapshot{}, Stimulus{Kind: Observe}); !errors.Is(err, ErrInvalid) {
		t.Fatal("未知计划格式被当作空匹配", err)
	}
	for _, p := range []*Plan{compileTest(t, fridge()), checkpointPlan(t, fridge())} {
		h := host(t, p)
		h.lifecycle(Activate)
		wrong := 2
		if p.def.FormatVersion == 2 {
			wrong = 0
		}
		// 即使匹配了语义摘要，错误格式也不得在候选未命中时当作空结果确认。
		h.state.FormatVersion = wrong
		for _, e := range []Envelope{pointAt("in", 1, 1, decimal(9)), manual()} {
			in := Stimulus{Kind: Observe, Now: e.ReceiveTime, Envelope: e}
			if _, err := p.Step(t.Context(), h.frame, h.state, in); !errors.Is(err, ErrInvalid) {
				t.Fatal("跨格式状态被接管", err)
			}
		}
	}
	d := pairGraph("ALL_SUCCESS")
	for _, p := range []*Plan{compileTest(t, d), checkpointPlan(t, d)} {
		start := stepOnce(t, p, manual(), Frame{})
		if start.Cursor == nil {
			t.Fatal(start)
		}
		wrong := 2
		if p.def.FormatVersion == 2 {
			wrong = 0
		}
		cursor := *start.Cursor
		cursor.FormatVersion = wrong
		receipt := Receipt{Path: "fan/alpha/left", Time: wall(10), Status: "ACCEPTED", Revision: 1}
		if _, err := p.Resume(t.Context(), cursor, receipt); !errors.Is(err, ErrInvalid) {
			t.Fatal("跨格式游标被接管", err)
		}
	}
}

func FuzzCheckpointVersion2(f *testing.F) {
	s, c := exampleState(), exampleCursor()
	s.FormatVersion, c.FormatVersion = 2, 2
	data, err := s.MarshalBinary()
	if err != nil {
		f.Fatal(err)
	}
	pending, err := c.MarshalBinary()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(false, data[len(stateHeaderV2)+sha256.Size:])
	f.Add(true, pending[len(cursorHeaderV2)+sha256.Size:])
	f.Add(false, []byte(`{"FormatVersion":2,"FormatVersion":0}`))
	f.Fuzz(func(t *testing.T, isCursor bool, body []byte) {
		if len(body) > maxCheckpoint {
			return
		}
		var record interface {
			MarshalBinary() ([]byte, error)
			UnmarshalBinary([]byte) error
		} = &Snapshot{}
		current, legacy := stateHeaderV2, stateHeader
		if isCursor {
			record, current, legacy = &Cursor{}, cursorHeaderV2, cursorHeader
		}
		if record.UnmarshalBinary(versionedFixture(current, body)) != nil {
			return
		}
		if record.UnmarshalBinary(signedFixture(legacy, body)) == nil {
			t.Fatal("新版载荷可当作旧版读取")
		}
		raw, err := record.MarshalBinary()
		if errors.Is(err, ErrBudget) {
			return
		}
		if err != nil || !bytes.HasPrefix(raw, []byte(current)) || record.UnmarshalBinary(raw) != nil {
			t.Fatal("二次恢复失败或错误降级", err)
		}
	})
}

func TestCheckpointVersionWaitingProof(t *testing.T) {
	d := fridge()
	w := d.Nodes[0].Window
	w.Lateness, w.EnterFor, w.MaxGap = new(5*time.Second), 10*time.Second, 20*time.Second
	p := checkpointPlan(t, d)
	for _, interrupted := range []bool{true, false} {
		h := host(t, p)
		h.feed(0, 10)
		if h.state.FormatVersion != 2 || len(h.timers) != 1 {
			t.Fatal(h.state)
		}
		early := h.wakeWith(h.timers[0], wall(4999))
		if early.Changed || !reason(early, "STALE_TIMER") {
			t.Fatal("提前通知不能推进", early)
		}
		h.wake()
		if len(h.timers) != 2 || h.timers[1].Generation <= h.timers[0].Generation {
			t.Fatal(h.timers)
		}
		original := h.timers[1]
		if interrupted {
			h.obs(pointAt("clear", 10000, 15000, decimal(2)))
		}
		stale := h.wakeWith(h.timers[0], original.FireTime)
		if stale.Changed || !reason(stale, "STALE_TIMER") {
			t.Fatal("旧代通知越代", stale)
		}
		decision := h.wakeWith(original, original.FireTime)
		if !decision.Changed || h.state.FormatVersion != 2 || len(h.actions) != boolCount(!interrupted) {
			t.Fatal("未优先处理同刻已提交的中断", decision)
		}
		if !interrupted && (decision.Cursor == nil || decision.Cursor.FormatVersion != 2) {
			t.Fatal("窗口动作游标版本错误", decision)
		}
		repeated := h.wakeWith(original, wall(16000))
		if repeated.Changed || !reason(repeated, "STALE_TIMER") || len(repeated.Actions) != 0 {
			t.Fatal("重投重复推进", repeated)
		}
	}
}

func TestCheckpointVersionLateReceipt(t *testing.T) {
	p := checkpointPlan(t, pairGraph("ALL_SUCCESS"))
	start := stepOnce(t, p, manual(), Frame{})
	if start.Cursor == nil || start.Cursor.FormatVersion != 2 {
		t.Fatal(start)
	}
	const left, right = "fan/alpha/left", "fan/beta/right"
	pending := resume(t, p, start.Cursor, right, "ACCEPTED", 1, 2)
	older := resume(t, p, pending.Cursor, right, "FAILED", 2, 1)
	if older.Required || len(older.Actions) != 0 || older.Cursor.Pending[right].Revision != 2 {
		t.Fatal("旧回执覆盖新修订", older)
	}
	wait := resume(t, p, older.Cursor, left, "ACCEPTED", 3, 1)
	late := resume(t, p, wait.Cursor, right, "SUCCEEDED", 10001, 3)
	if late.Outcome != "UNKNOWN" || late.Cursor != nil || len(late.Actions) != 0 {
		t.Fatal("过期回执触发后继", late)
	}
	next := resume(t, p, wait.Cursor, right, "SUCCEEDED", 4, 3)
	if !slices.Equal(paths(next), []string{"final"}) || next.Cursor == nil || next.Cursor.FormatVersion != 2 {
		t.Fatal(next)
	}
	repeated := resume(t, p, next.Cursor, right, "SUCCEEDED", 5, 3)
	if repeated.Required || len(repeated.Actions) != 0 {
		t.Fatal("已推进回执重复执行", repeated)
	}
}

func TestCheckpointVersions(t *testing.T) {
	s, c := exampleState(), exampleCursor()
	oldState, err := s.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	oldCursor, err := c.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	s.FormatVersion, c.FormatVersion = 2, 2
	const stateV2, cursorV2 = "rstate/2", "rcursor/2"
	data, err := s.MarshalBinary()
	if err != nil || !bytes.HasPrefix(data, []byte(stateV2)) {
		t.Fatal("状态版本错误", err)
	}
	pending, err := c.MarshalBinary()
	if err != nil || !bytes.HasPrefix(pending, []byte(cursorV2)) {
		t.Fatal("游标版本错误", err)
	}
	var recovered Snapshot
	var restored Cursor
	if err := recovered.UnmarshalBinary(data); err != nil || recovered.FormatVersion != 2 {
		t.Fatal(recovered, err)
	}
	if err := restored.UnmarshalBinary(pending); err != nil || restored.FormatVersion != 2 {
		t.Fatal(restored, err)
	}
	stateBody := data[len(stateV2)+sha256.Size:]
	cursorBody := pending[len(cursorV2)+sha256.Size:]
	if !bytes.Equal(data, versionedFixture(stateV2, stateBody)) || !bytes.Equal(pending, versionedFixture(cursorV2, cursorBody)) {
		t.Fatal("新摘要未覆盖版本和检查点种类")
	}
	for _, bad := range [][]byte{
		signedFixture(stateV2, stateBody), signedFixture(stateHeader, stateBody),
		versionedFixture(stateV2, oldState[len(stateHeader)+sha256.Size:]),
		versionedFixture("rstate/3", stateBody), versionedFixture(stateV2, cursorBody),
		versionedFixture(stateV2, bytes.Repeat([]byte(" "), maxCheckpoint)),
		pending, data[:len(data)-1],
	} {
		if err := recovered.UnmarshalBinary(bad); err == nil {
			t.Fatal("接受错误状态")
		}
		if again, err := recovered.MarshalBinary(); err != nil || !bytes.Equal(again, data) {
			t.Fatal("恢复错误破坏原状态", err)
		}
	}
	for _, bad := range [][]byte{
		signedFixture(cursorV2, cursorBody), signedFixture(cursorHeader, cursorBody),
		versionedFixture(cursorV2, oldCursor[len(cursorHeader)+sha256.Size:]),
		versionedFixture("rcursor/3", cursorBody), versionedFixture(cursorV2, stateBody),
		data, pending[:len(pending)-1],
	} {
		if err := restored.UnmarshalBinary(bad); err == nil {
			t.Fatal("接受错误游标")
		}
		if again, err := restored.MarshalBinary(); err != nil || !bytes.Equal(again, pending) {
			t.Fatal("恢复错误破坏原游标", err)
		}
	}
	s.Key.TenantID = strings.Repeat("t", maxCheckpoint)
	c.Cause.MID = strings.Repeat("x", maxCheckpoint)
	if _, err := s.MarshalBinary(); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
	if _, err := c.MarshalBinary(); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
	for _, version := range []int{-1, 1, 3} {
		recovered.FormatVersion, restored.FormatVersion = version, version
		if _, err := recovered.MarshalBinary(); !errors.Is(err, ErrInvalid) {
			t.Fatal(version, err)
		}
		if _, err := restored.MarshalBinary(); !errors.Is(err, ErrInvalid) {
			t.Fatal(version, err)
		}
	}
}
