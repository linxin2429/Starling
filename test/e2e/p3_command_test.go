//go:build e2e

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// 每次只创建进程内 SDK 模拟设备。唯一可写值只留在本测试进程，不连接物理设备。
const p3CommandModel = `{
  "schema":"starling.tsl/v1",
  "properties":[
    {"identifier":"temp","name":"温度","dataType":{"type":"double","specs":{"unit":"℃"}},"accessMode":"r"},
    {"identifier":"current","name":"回显温度","dataType":{"type":"double","specs":{"unit":"℃"}},"accessMode":"rw"}
  ]
}`

func p3CommandRule() *rulev1.Rule {
	spec := p3TemperatureRule(&rulev1.RuleActionNode{
		Inputs: []*rulev1.RuleAssignment{{
			Key: "current", Type: rulev1.RuleValue_TYPE_DOUBLE, Unit: "℃",
			Source: &rulev1.RuleAssignment_Expression{Expression: "obs.temp"},
		}},
		Completion: new(rulev1.RuleActionNode_COMPLETION_SUCCEEDED), Timeout: durationpb.New(30 * time.Second),
		Effect: &rulev1.RuleActionNode_SetProperty{SetProperty: &rulev1.RuleDeviceAction{
			Selector: &rulev1.RuleDeviceAction_Current{Current: &emptypb.Empty{}}, Method: "current",
		}},
	})
	spec.Kind = rulev1.Rule_KIND_SCENE
	return spec
}

type p3CommandReceipt struct {
	mid   string
	value float64
}

func p3CommandHandler(count *atomic.Int32, ch chan<- p3CommandReceipt) func(context.Context, device.PropertySet) error {
	return func(ctx context.Context, req device.PropertySet) error {
		var value float64
		if len(req.Params) != 1 || json.Unmarshal(req.Params["current"], &value) != nil {
			return device.Error(10101, "invalid projection")
		}
		count.Add(1)
		select {
		case ch <- p3CommandReceipt{mid: req.ID, value: value}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// 在规则尚未获准时，先由租户管理员经普通受权的指令 API 验证指定产品的回显。
// 仅返回此次隔离测试投递的身份和版本，审批者据此核对静态许可，没有去重或允许重试的声明。
func (s *sdkTestProduct) p3CommandEvidence(t *testing.T, d *devicev1.Device, ch <-chan p3CommandReceipt) {
	t.Helper()
	c := s.call(t, d, "setProperties", &commandv1.SetDevicePropertiesRequest{
		Properties: commandArgs(t, "current", 7.5), RequestId: uuid.NewV4().String(),
	})
	s.success(t, c)
	echo := sdkNext(t, ch)
	require.Equal(t, c.GetName(), "commands/"+echo.mid)
	require.Equal(t, 7.5, echo.value)
	require.Equal(t, d.GetName(), c.GetDevice())
	require.False(t, c.GetDeliveryUnconfirmed())
	require.EqualValues(t, 1, c.GetAttempts())
	data, err := json.Marshal(map[string]any{
		"tenant_id":  requireEnv(t, "RULE_SUB_TENANT_ID")["RULE_SUB_TENANT_ID"],
		"product_id": p3ID(t, s.product.GetName()), "model_version": s.product.GetThingModelVersion(), "script_version": s.product.GetScriptVersion(),
		"kind": "set", "identifier": "current", "risk": "normal", "simulator": "sdk/device-go",
		"device_id": p3ID(t, d.GetName()), "command_mid": echo.mid, "value": echo.value, "attempts": c.GetAttempts(), "state": "SUCCEEDED",
	}, json.Deterministic(true))
	require.NoError(t, err)
	t.Logf("P3_COMMAND_EVIDENCE=%s", data)
	t.Logf("P3_COMMAND_EVIDENCE_SHA256=%x", sha256.Sum256(data))
}

func (r *p3Rule) commandExecution(t *testing.T, mid string) {
	t.Helper()
	query := url.Values{"filter": {"rule = \"" + r.rule.GetName() + "\""}}
	var list rulev1.ListRuleExecutionsResponse
	r.owner.p3Await(t, "ruleExecutions?"+query.Encode(), &list, func() bool { return len(list.GetRuleExecutions()) > 0 })
	require.Len(t, list.GetRuleExecutions(), 1)
	_, action := r.singleAction(t, list.GetRuleExecutions()[0].GetName(), "send")
	require.Equal(t, mid, action.GetDownstreamId())
	require.Positive(t, action.GetDownstreamRevision())
}

// TestP3RuleDeviceAction 默认核实静态审批之前禁止发布。只有隔离环境已分别配置 command 和 rule 许可，
// 且明确传入匹配产品 UUID 时才走完整的规则下行，否则不尝试绕过专用的命令目标清单。
func TestP3RuleDeviceAction(t *testing.T) {
	owner := newGateway(t).p3Subscriber(t)
	product := owner.p3SeedProduct(t, "command", p3CommandModel)
	approved := os.Getenv("IOT_E2E_P3_COMMAND_APPROVED_PRODUCT_ID")
	if approved != "" {
		require.Equal(t, p3ID(t, product.product.GetName()), approved, "与本地审批的专用产品不符")
	}
	d, c := product.p3SeedDevice(t)
	values := make(chan p3CommandReceipt, 2)
	var count atomic.Int32
	require.NoError(t, c.HandlePropertySet(p3CommandHandler(&count, values)))
	sdkRun(t, c)
	product.state(t, d, devicev1.Device_STATE_ONLINE)
	rule := owner.p3CreateRule(t, p3CommandRule(), &rulev1.RuleBinding{DisplayName: "仅本次模拟设备", Product: product.product.GetName(), Devices: []string{d.GetName()}})
	if approved == "" {
		rule.validate(t)
		denied := owner.call(t, http.MethodPost, "/api/v1/"+rule.rule.GetName()+":preview", &rulev1.PreviewRuleRequest{Etag: rule.rule.GetEtag()})
		require.Equal(t, http.StatusForbidden, denied.status, denied.body.Reason)
		require.Equal(t, errorx.ReasonPermissionDenied, denied.body.Reason)
		require.Zero(t, count.Load())
		rule.drop(t)
		product.p3CommandEvidence(t, d, values)
	} else {
		rule.publish(t)
		p3Report(t, c, clock.Real().Now(), device.Properties{"temp": 8.5})
		echo := sdkNext(t, values)
		require.Equal(t, 8.5, echo.value)
		command := product.commandRecord(t, "commands/"+echo.mid)
		product.success(t, command)
		require.Equal(t, d.GetName(), command.GetDevice())
		require.Equal(t, commandv1.Command_TYPE_PROPERTY_SET, command.GetType())
		require.False(t, command.GetDeliveryUnconfirmed())
		require.EqualValues(t, 1, command.GetAttempts())
		rule.commandExecution(t, echo.mid)
		rule.remove(t)
	}
	require.EqualValues(t, 1, count.Load())
}
