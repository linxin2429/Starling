package lro

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStepContext(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("boom")
	big := json.RawMessage(`"` + strings.Repeat("x", MaxCheckpointBytes) + `"`)
	tests := []struct {
		name       string
		finalizing bool
		call       func(sc StepContext) error
		wantErr    bool
		want       outcomeKind
	}{
		{"推进", false, func(sc StepContext) error { return sc.Advance(json.RawMessage(`{"c":1}`), nil, 50) }, false, outAdvance},
		{"检查点过大", false, func(sc StepContext) error { return sc.Advance(big, nil, 0) }, true, outNone},
		{"结果不是 JSON", false, func(sc StepContext) error { return sc.Advance(nil, json.RawMessage(`{`), 0) }, true, outNone},
		{"进度为负", false, func(sc StepContext) error { return sc.Advance(nil, nil, -1) }, true, outNone},
		{"成功", false, func(sc StepContext) error { return sc.Succeed(json.RawMessage(`{"n":1}`)) }, false, outSucceed},
		{"成功结果非法", false, func(sc StepContext) error { return sc.Succeed(json.RawMessage(`x`)) }, true, outNone},
		{"失败", false, func(sc StepContext) error { return sc.Fail(errBoom) }, false, outFail},
		{"失败缺少错误", false, func(sc StepContext) error { return sc.Fail(nil) }, true, outNone},
		{"以取消结束", false, func(sc StepContext) error { return sc.Finish(StateCanceled, nil) }, false, outFinish},
		{"以失败结束", false, func(sc StepContext) error { return sc.Finish(StateFailed, errBoom) }, false, outFinish},
		{"以失败结束缺少错误", false, func(sc StepContext) error { return sc.Finish(StateFailed, nil) }, true, outNone},
		{"以成功结束带错误", false, func(sc StepContext) error { return sc.Finish(StateSucceeded, errBoom) }, true, outNone},
		{"目标不是终态", false, func(sc StepContext) error { return sc.Finish(StateRunning, nil) }, true, outNone},
		{"收尾步骤中不能 Finish", true, func(sc StepContext) error { return sc.Finish(StateCanceled, nil) }, true, outNone},
		{"收尾步骤中不能 Advance", true, func(sc StepContext) error { return sc.Advance(nil, nil, 1) }, true, outNone},
		{"收尾步骤中不能 Fail", true, func(sc StepContext) error { return sc.Fail(errBoom) }, true, outNone},
		{"收尾步骤中写入结果", true, func(sc StepContext) error { return sc.Succeed(json.RawMessage(`{}`)) }, false, outSucceed},
		{"重复给出结果", false, func(sc StepContext) error {
			if err := sc.Succeed(nil); err != nil {
				return err
			}
			return sc.Fail(errBoom)
		}, true, outSucceed},
		{"重复推进", false, func(sc StepContext) error {
			_ = sc.Advance(nil, nil, 1)
			return sc.Advance(nil, nil, 2)
		}, true, outAdvance},
		{"推进后成功", false, func(sc StepContext) error {
			_ = sc.Advance(nil, nil, 1)
			return sc.Succeed(nil)
		}, true, outAdvance},
		{"推进后结束", false, func(sc StepContext) error {
			_ = sc.Advance(nil, nil, 1)
			return sc.Finish(StateCanceled, nil)
		}, true, outAdvance},
	}
	for _, tt := range tests {
		sc := &stepContext{finalizing: tt.finalizing}
		err := tt.call(sc)
		if tt.wantErr {
			require.ErrorIs(t, err, ErrInvalidTask, tt.name)
		} else {
			require.NoError(t, err, tt.name)
		}
		assert.Equal(t, tt.want, sc.kind, tt.name)
	}
}

func TestStateAndJSONHelpers(t *testing.T) {
	t.Parallel()
	for s, want := range map[State]bool{
		StateQueued: false, StateRunning: false, StateSucceeded: true, StateFailed: true, StateCanceled: true,
	} {
		assert.Equal(t, want, s.Terminal(), string(s))
	}
	for kind, ok := range map[string]bool{
		"import": true, "export_v2": true, "": false, "Import": false, "1x": false, "a-b": false,
		strings.Repeat("a", 33): false,
	} {
		assert.Equal(t, ok, validKind(kind) == nil, kind)
	}
	assert.JSONEq(t, `{}`, string(orEmpty(nil)))
	require.NoError(t, checkJSON("p", json.RawMessage(" \n{}"), 10, true))
	require.Error(t, checkJSON("p", json.RawMessage(`"s"`), 10, true))
}
