package engine

import (
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/emptypb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
)

// TestRuleShadowActionContract 校验影子动作的设备选择、标量输入和完成条件。
func TestRuleShadowActionContract(t *testing.T) {
	t.Parallel()
	target := &rulev1.RuleShadowAction{Selector: &rulev1.RuleShadowAction_Current{Current: &emptypb.Empty{}}}
	act := &rulev1.RuleActionNode{Effect: &rulev1.RuleActionNode_WriteShadow{WriteShadow: target}}
	assert.Error(t, protovalidate.Validate(act), "至少一个期望键")
	input := &rulev1.RuleAssignment{Key: "level", Type: rulev1.RuleValue_TYPE_INT, Source: &rulev1.RuleAssignment_Expression{Expression: "1"}}
	act.Inputs = []*rulev1.RuleAssignment{input}
	require.NoError(t, protovalidate.Validate(act))
	act.Inputs = append(act.Inputs, input)
	assert.Error(t, protovalidate.Validate(act), "重复期望键")
	act.Inputs = act.Inputs[:1]
	target.Selector = nil
	assert.Error(t, protovalidate.Validate(act), "缺少设备选择")
	target.Selector = &rulev1.RuleShadowAction_Device{Device: "devices/0193a1b2-0000-7000-8000-0000000000d1"}
	act.Completion = new(rulev1.RuleActionNode_COMPLETION_ACCEPTED)
	require.NoError(t, protovalidate.Validate(act))
	input.Type = rulev1.RuleValue_TYPE_RESOURCE
	assert.Error(t, protovalidate.Validate(act), "不能把资源引用写入期望值")
	input.Type = rulev1.RuleValue_TYPE_INT
	act.Completion = new(rulev1.RuleActionNode_COMPLETION_SUCCEEDED)
	assert.Error(t, protovalidate.Validate(act), "写入不代表设备已执行")
}
