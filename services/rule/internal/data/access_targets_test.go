package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

func TestAccessFixedLookup(t *testing.T) {
	tenant, id := idgen.NewString(), idgen.NewString()
	ctx := scopeTokenContext(t)
	var version int64 = 4
	var fail error
	lookup := func(ctx context.Context, tenantID, target string, revision int64) (ruleengine.Target, error) {
		checkAccessService(ctx, t)
		assert.Equal(t, tenant, tenantID)
		assert.Equal(t, id, target)
		assert.Equal(t, int64(4), revision)
		return ruleengine.Target{Revision: version}, fail
	}
	a := Access{Subscription: lookup, Sink: lookup}
	action := ruleengine.Action{Target: id, Revision: 4}
	for _, kind := range []ruleengine.ActionKind{ruleengine.Subscription, ruleengine.Sink} {
		action.Kind = kind
		target, err := a.Target(ctx, tenant, action)
		require.NoError(t, err)
		assert.Equal(t, version, target.Revision)
	}
	version++
	_, err := a.Target(ctx, tenant, action)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	fail = errors.New("异常")
	_, err = a.Target(ctx, tenant, action)
	require.ErrorIs(t, err, fail)
	a.Sink = nil
	_, err = a.Target(ctx, tenant, action)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	action.Kind = ruleengine.Notify
	_, err = a.Target(ctx, tenant, action)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	action.Kind = ruleengine.Delay
	_, err = a.Target(ctx, tenant, action)
	require.ErrorIs(t, err, catalog.ErrDenied)
	_, err = a.Target(ctx, "", action)
	require.ErrorIs(t, err, catalog.ErrDenied)
}

type accessNotifyRPC struct {
	notifyv1.InternalServiceClient
	t      *testing.T
	tenant string
	route  *notifyv1.GetRouteResponse
	err    error
}

func (c *accessNotifyRPC) GetRoute(ctx context.Context, q *notifyv1.GetRouteRequest, _ ...grpc.CallOption) (
	*notifyv1.GetRouteResponse, error,
) {
	checkAccessService(ctx, c.t)
	assert.Equal(c.t, c.tenant, q.GetTenantId())
	assert.Equal(c.t, c.route.GetRouteId(), q.GetRouteId())
	assert.Equal(c.t, int64(2), q.GetRouteRevision())
	return c.route, c.err
}

func accessRoute() (*notifyv1.GetRouteResponse, ruleengine.Action) {
	route := &notifyv1.GetRouteResponse{
		Enabled: true, Sources: []eventv1.NotificationSource{notificationSource},
		RouteId: idgen.NewString(), RouteRevision: 2, Digest: make([]byte, 32), DeliveryCapable: true,
		MaxAge: durationpb.New(time.Hour),
		Variables: []*notifyv1.Variable{
			{Key: "event", Type: notifyv1.VariableType_VARIABLE_TYPE_ENUM, Required: true, Choices: []string{"SENSOR"}},
			{Key: "count", Type: notifyv1.VariableType_VARIABLE_TYPE_INTEGER, Minimum: 1, Maximum: 4},
			{Key: "business_id", Type: notifyv1.VariableType_VARIABLE_TYPE_ID, MaxBytes: 10},
			{Key: "time", Type: notifyv1.VariableType_VARIABLE_TYPE_TIME},
			{
				Key: "alarm_id", Type: notifyv1.VariableType_VARIABLE_TYPE_ID, Required: true,
				Sources: []eventv1.NotificationSource{eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM},
			},
		},
	}
	action := ruleengine.Action{
		Kind: ruleengine.Notify, Target: route.GetRouteId(), Revision: 2, Completion: "SUCCEEDED",
		Inputs: []ruleengine.Assignment{
			{Key: "event", Literal: &ruleengine.Value{Type: ruleengine.Text, Text: "SENSOR"}},
			{Key: "count", Literal: &ruleengine.Value{Type: ruleengine.Int, Int: 4}},
			{Key: "business_id", Literal: &ruleengine.Value{Type: ruleengine.Resource, Text: "REF_7"}},
			{Key: "time", Literal: &ruleengine.Value{Type: ruleengine.Date, Int: 1000}},
		},
	}
	return route, action
}

func TestAccessNotification(t *testing.T) {
	ctx := scopeTokenContext(t)
	route, action := accessRoute()
	client := &accessNotifyRPC{t: t, tenant: idgen.NewString(), route: route}
	a := Access{Notifications: client}
	target, err := a.Target(ctx, client.tenant, action)
	require.NoError(t, err)
	assert.True(t, target.CanComplete)
	assert.Equal(t, int64(2), target.Revision)
	assert.Len(t, target.Inputs, 4)
	assert.Equal(t, ruleengine.Text, target.Inputs["event"].Type)
	assert.Equal(t, ruleengine.Int, target.Inputs["count"].Type)
	assert.Equal(t, ruleengine.Date, target.Inputs["time"].Type)
	assert.Equal(t, ruleengine.Resource, target.Inputs["business_id"].Type)
	assert.NotContains(t, target.Inputs, "alarm_id")
	action.Inputs = action.Inputs[:1]
	action.Completion = "ACCEPTED"
	route.DeliveryCapable = false
	target, err = a.Target(ctx, client.tenant, action)
	require.NoError(t, err)
	assert.False(t, target.CanComplete)
	client.err = errors.New("下游不可用")
	_, err = a.Target(ctx, client.tenant, action)
	require.ErrorIs(t, err, client.err)
}

func TestAccessRejectNotification(t *testing.T) {
	for name, alter := range map[string]func(*notifyv1.GetRouteResponse, *ruleengine.Action){
		"路由禁用":  func(r *notifyv1.GetRouteResponse, _ *ruleengine.Action) { r.Enabled = false },
		"修订不匹配": func(r *notifyv1.GetRouteResponse, _ *ruleengine.Action) { r.RouteRevision++ },
		"未授权来源": func(r *notifyv1.GetRouteResponse, _ *ruleengine.Action) { r.Sources = nil },
		"缺少证明":  func(r *notifyv1.GetRouteResponse, _ *ruleengine.Action) { r.Digest = nil },
		"无送达证明": func(r *notifyv1.GetRouteResponse, _ *ruleengine.Action) { r.DeliveryCapable = false },
		"类型未知":  func(r *notifyv1.GetRouteResponse, _ *ruleengine.Action) { r.Variables[0].Type = 0 },
		"重复定义": func(r *notifyv1.GetRouteResponse, _ *ruleengine.Action) {
			r.Variables = append(r.Variables, r.Variables[0])
		},
		"过期":   func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Timeout = time.Second },
		"缺少必填": func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Inputs = nil },
		"越界":   func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Inputs[1].Literal.Int = 5 },
		"重复参数": func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Inputs[1].Key = "event" },
		"其他来源": func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Inputs[1].Key = "alarm_id" },
		"类型不符": func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Inputs[1].Literal.Type = ruleengine.Date },
		"自由文字": func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Inputs[0].Literal.Text = "text" },
		"编号超长": func(_ *notifyv1.GetRouteResponse, a *ruleengine.Action) { a.Inputs[2].Literal.Text = "01234567890" },
	} {
		t.Run(name, func(t *testing.T) {
			r, a := accessRoute()
			alter(r, &a)
			_, err := routeTarget(r, a)
			require.Error(t, err)
		})
	}
}

type accessAlarmRPC struct {
	alarmv1.InternalServiceClient
	t          *testing.T
	tenant, id string
	target     *alarmv1.GetSignalTargetResponse
	err        error
}

func (c *accessAlarmRPC) GetSignalTarget(ctx context.Context, q *alarmv1.GetSignalTargetRequest, _ ...grpc.CallOption) (
	*alarmv1.GetSignalTargetResponse, error,
) {
	checkAccessService(ctx, c.t)
	assert.Equal(c.t, c.tenant, q.GetTenantId())
	assert.Equal(c.t, c.id, q.GetPolicyId())
	assert.Equal(c.t, int64(3), q.GetRevision())
	return c.target, c.err
}

func TestAccessSignal(t *testing.T) {
	c := &accessAlarmRPC{t: t, tenant: idgen.NewString(), id: idgen.NewString()}
	ctx := scopeTokenContext(t)
	a := Access{Alarms: c}
	action := ruleengine.Action{Kind: ruleengine.Signal, Signal: "RAISE", Target: c.id, Revision: 3}
	_, err := a.Signal(ctx, "", action)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	c.err = errors.New("内部调用失败")
	_, err = a.Signal(ctx, c.tenant, action)
	require.ErrorIs(t, err, c.err)
	c.err = nil
	c.target = &alarmv1.GetSignalTargetResponse{
		ProductId: idgen.NewString(), DeviceIds: []string{idgen.NewString()},
		AllowedSignals:  []alarmv1.SignalKind{alarmv1.SignalKind_SIGNAL_KIND_RAISE},
		DedupDimensions: []*alarmv1.DedupDimension{{Identifier: "high", Type: "BOOL", Constant: "true"}},
	}
	got, err := a.Signal(ctx, c.tenant, action)
	require.NoError(t, err)
	assert.Equal(t, c.target.GetDeviceIds(), got.DeviceIDs)
	assert.Equal(t, c.target.GetProductId(), got.ProductID)
	require.Len(t, got.Dimensions, 1)
	assert.Equal(t, "high", got.Dimensions[0].Identifier)
	assert.Equal(t, "true", got.Dimensions[0].Constant)
	for _, direction := range []string{"CLEAR", "UNSPECIFIED"} {
		action.Signal = direction
		_, err = a.Signal(ctx, c.tenant, action)
		require.ErrorIs(t, err, catalog.ErrDenied)
	}
	action.Signal = "RAISE"
	c.target.DedupDimensions = append(c.target.DedupDimensions, c.target.GetDedupDimensions()[0])
	_, err = a.Signal(ctx, c.tenant, action)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	c.target.DedupDimensions = nil
	c.target.DeviceIds = append(c.target.DeviceIds, c.target.GetDeviceIds()[0])
	_, err = a.Signal(ctx, c.tenant, action)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	c.target.DeviceIds = nil
	_, err = a.Signal(ctx, c.tenant, action)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
}

func TestAccessCommand(t *testing.T) {
	base := rulecommand.Target{
		TenantID: idgen.NewString(), ProductID: idgen.NewString(), ModelVersion: 3, ScriptVersion: 2,
		Risk: "normal", EvidenceSHA256: strings.Repeat("b", 64),
	}
	msg, service, prop := base, base, base
	msg.Kind, msg.Identifier = "message", "meter/zone/1"
	prop.Kind, prop.Identifier = "set", "limit"
	service.Kind, service.Identifier, service.Risk = "invoke", "restart", "dangerous"
	service.DedupKey, service.RetryHorizon, service.DedupRetention = "device_message_id", 10*time.Minute, 20*time.Minute
	targets := rulecommand.Targets{Revision: 4, Entries: []rulecommand.Target{msg, service, prop}}
	commands, err := targets.Compile()
	require.NoError(t, err)
	a := Access{Commands: commands}
	model := catalog.Model{ProductID: base.ProductID, Version: base.ModelVersion, ScriptVersion: base.ScriptVersion}
	for _, tc := range []struct {
		kind               ruleengine.ActionKind
		filter, method     string
		allowed, dangerous bool
	}{
		{ruleengine.PublishTopic, "meter/+/1", msg.Identifier, true, false},
		{ruleengine.M2M, "meter/#", msg.Identifier, true, false},
		{ruleengine.M2M, msg.Identifier, msg.Identifier, true, false},
		{ruleengine.M2M, "meter/+", msg.Identifier, false, false},
		{ruleengine.PublishTopic, "meter/#", "meter/zone/2", false, false},
		{ruleengine.PublishTopic, "meter/#", "meter/+/1", false, false},
		{ruleengine.InvokeService, "", service.Identifier, true, true},
		{ruleengine.SetProperty, "", prop.Identifier, true, false},
		{ruleengine.Delay, "", "delay", false, false},
	} {
		t.Run(string(tc.kind)+"/"+tc.filter+"/"+tc.method, func(t *testing.T) {
			model.Topics = map[string]bool{tc.filter: false}
			action := ruleengine.Action{Kind: tc.kind, Target: idgen.NewString(), Method: tc.method, Inputs: []ruleengine.Assignment{{Key: tc.method}}}
			risk, checkErr := a.Command(t.Context(), base.TenantID, model, action)
			if !tc.allowed {
				require.ErrorIs(t, checkErr, catalog.ErrDenied)
				return
			}
			require.NoError(t, checkErr)
			assert.Equal(t, targets.Revision, risk.Revision)
			assert.NotZero(t, risk.Digest)
			assert.Equal(t, tc.dangerous, risk.Dangerous)
			assert.Equal(t, !tc.dangerous, risk.MayRepeat)
		})
	}
	model.Topics = map[string]bool{"meter/#": false}
	_, err = a.Command(t.Context(), base.TenantID, model, ruleengine.Action{
		Kind: ruleengine.M2M, Target: "current", Method: msg.Identifier,
	})
	require.ErrorIs(t, err, catalog.ErrDenied)
	model.ScriptVersion++
	_, err = a.Command(t.Context(), base.TenantID, model, ruleengine.Action{Kind: ruleengine.InvokeService, Method: "restart"})
	require.ErrorIs(t, err, catalog.ErrDenied)
}

type accessScriptRPC struct {
	t            *testing.T
	tenant, rule string
	script       catalog.Script
	in           scriptclient.Input
	status       scriptv1.ScriptOutput_Status
	err          error
}

func (c *accessScriptRPC) RunDraftRuleScript(ctx context.Context, tenant, rule uuid.UUID, nodeID, source string, in scriptclient.Input) (
	scriptclient.DraftResult, error,
) {
	checkAccessService(ctx, c.t)
	assert.Equal(c.t, c.tenant, tenant.String())
	assert.Equal(c.t, c.rule, rule.String())
	assert.Equal(c.t, c.script.Source, source)
	assert.Equal(c.t, c.script.NodeID, nodeID)
	assert.Equal(c.t, "sample", in.ID)
	c.in = in
	out := scriptclient.Output{Status: c.status}
	if c.status == scriptv1.ScriptOutput_STATUS_OK {
		out.Data = []byte(`{"value":1}`)
	}
	return scriptclient.DraftResult{Output: out}, c.err
}

func TestAccessDraftScripts(t *testing.T) {
	ctx := scopeTokenContext(t)
	c := &accessScriptRPC{t: t, tenant: idgen.NewString(), rule: idgen.NewString(), status: scriptv1.ScriptOutput_STATUS_OK}
	a := Access{Scripts: c}
	s := catalog.Script{NodeID: "convert", Source: "return input"}
	sum := sha256.Sum256([]byte(s.Source))
	s.Digest = hex.EncodeToString(sum[:])
	c.script = s
	require.NoError(t, a.ValidateScript(ctx, c.tenant, c.rule, s))
	assert.Equal(t, []byte("{}"), c.in.Data)
	value, reason, err := a.TestScript(ctx, c.tenant, c.rule, s, []byte(`{"value":3}`))
	require.NoError(t, err)
	assert.Empty(t, reason)
	assert.Equal(t, []byte(`{"value":3}`), c.in.Data)
	assert.Equal(t, []byte(`{"value":1}`), value)
	c.status = scriptv1.ScriptOutput_STATUS_EXCEPTION
	require.NoError(t, a.ValidateScript(ctx, c.tenant, c.rule, s))
	value, reason, err = a.TestScript(ctx, c.tenant, c.rule, s, []byte("{}"))
	require.NoError(t, err)
	assert.Nil(t, value)
	assert.Equal(t, "EXCEPTION", reason)
	for _, status := range []scriptv1.ScriptOutput_Status{
		scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, scriptv1.ScriptOutput_STATUS_TIMEOUT,
		scriptv1.ScriptOutput_STATUS_UNSPECIFIED,
	} {
		c.status = status
		require.Error(t, a.ValidateScript(ctx, c.tenant, c.rule, s))
	}
	c.err = scriptclient.ErrPoolUnavailable
	require.ErrorIs(t, a.ValidateScript(ctx, c.tenant, c.rule, s), c.err)
	require.ErrorIs(t, a.ValidateScript(ctx, "", c.rule, s), catalog.ErrDenied)
	require.ErrorIs(t, a.ValidateScript(ctx, c.tenant, "", s), catalog.ErrMissing)
	a.Scripts = nil
	require.ErrorIs(t, a.ValidateScript(ctx, c.tenant, c.rule, s), catalog.ErrIncomplete)
	s.Source = "other"
	require.ErrorIs(t, a.ValidateScript(ctx, c.tenant, c.rule, s), scriptclient.ErrScriptCorrupted)
}

func TestAccessCommandReservedKey(t *testing.T) {
	t.Parallel()
	msg := rulecommand.Target{
		TenantID: idgen.NewString(), ProductID: idgen.NewString(), ModelVersion: 3,
		Kind: "message", Identifier: "target", Risk: "dangerous", EvidenceSHA256: strings.Repeat("1", 64),
		DedupKey: "action_id", RetryHorizon: 10 * time.Minute, DedupRetention: 20 * time.Minute,
	}
	targets := rulecommand.Targets{Revision: 1, Entries: []rulecommand.Target{msg}}
	commands, err := targets.Compile()
	require.NoError(t, err)
	a := Access{Commands: commands}
	model := catalog.Model{ProductID: msg.ProductID, Version: 3, Topics: map[string]bool{"target": false}}
	action := ruleengine.Action{Kind: ruleengine.M2M, Method: "target", Target: idgen.NewString()}
	risk, err := a.Command(t.Context(), msg.TenantID, model, action)
	require.NoError(t, err)
	assert.True(t, risk.Dangerous)
	action.Inputs = []ruleengine.Assignment{{Key: "action_id"}}
	_, err = a.Command(t.Context(), msg.TenantID, model, action)
	require.Error(t, err)
}
