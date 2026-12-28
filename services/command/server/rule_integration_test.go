//go:build integration

package server

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type ruleStub struct {
	rulev1.UnimplementedInternalServiceServer
	intents                       sync.Map
	grantEpoch                    atomic.Int64
	permits, checks               atomic.Int32
	disabled, revoked, regression atomic.Bool
}

func (s *ruleStub) AuthorizeCommandDispatch(_ context.Context, req *rulev1.AuthorizeCommandDispatchRequest) (
	*rulev1.AuthorizeCommandDispatchResponse, error,
) {
	s.permits.Add(1)
	original, ok := s.intents.Load(req.GetActionId())
	if !ok {
		return &rulev1.AuthorizeCommandDispatchResponse{}, nil
	}
	intent := original.(*commandv1.IssueRuleCommandRequest)
	digest, err := rulecommand.Digest(intent)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(req.GetRequestHash(), digest[:]) || req.GetDeviceId() != intent.GetDeviceId() ||
		req.GetVersionId() != intent.GetVersionId() || req.GetTenantId() != intent.GetTenantId() {
		return &rulev1.AuthorizeCommandDispatchResponse{}, nil
	}
	return &rulev1.AuthorizeCommandDispatchResponse{
		Allowed: true, Grant: intent.GetGrant(), TenantEpoch: intent.GetGrant().GetTenantEpoch(),
		ValidUntil: timestamppb.New(clock.Real().Now().Add(time.Second)),
	}, nil
}

func (s *iamStub) BatchCheckGrants(_ context.Context, req *iamv1.BatchCheckGrantsRequest) (
	*iamv1.BatchCheckGrantsResponse, error,
) {
	s.rules.checks.Add(1)
	item := req.GetChecks()[0]
	expected := item.GetExpectedEpochs()
	result := &iamv1.GrantResult{CheckId: item.GetCheckId(), Purpose: item.GetPurpose(), PrincipalEpoch: expected.GetPrincipalEpoch(), Uv: 1}
	res := &iamv1.BatchCheckGrantsResponse{
		TenantId: req.GetTenantId(), Enabled: true, TenantEpoch: expected.GetTenantEpoch(), GrantEpoch: expected.GetGrantEpoch(),
		CheckTime: timestamppb.Now(), Pv: 1, TenantRevision: 1, OrgTreeVersion: 1, Results: []*iamv1.GrantResult{result},
	}
	switch {
	case s.rules.revoked.Load():
		res.GrantEpoch++
		s.rules.grantEpoch.Store(res.GrantEpoch)
	case s.rules.regression.Load():
		res.TenantEpoch--
	case len(item.GetRequiredPermissions()) == 4 && item.GetPrincipalType() == commonv1.PrincipalType_PRINCIPAL_TYPE_USER:
		result.Allowed, result.Scope = true, iamv1.DataScope_DATA_SCOPE_ALL
	}
	return res, nil
}

func (e *stack) approvedTargets() rulecommand.Targets {
	return rulecommand.Targets{Revision: 1, Entries: []rulecommand.Target{{
		TenantID: e.tenant.String(), ProductID: e.product.String(), ModelVersion: 1, ScriptVersion: 1,
		Kind: "message", Identifier: "ctrl/on", Risk: "normal", EvidenceSHA256: strings.Repeat("b", 64),
	}}}
}

func (e *stack) ruleRequest(t *testing.T) *commandv1.IssueRuleCommandRequest {
	t.Helper()
	targets := e.approvedTargets()
	policy, err := targets.Approve(rulecommand.Selection{
		TenantID: e.tenant.String(), ProductID: e.product.String(), ModelVersion: 1, ScriptVersion: 1,
		Kind: "message", Identifiers: []string{"ctrl/on"},
	})
	require.NoError(t, err)
	now := clock.Real().Now().Truncate(time.Microsecond)
	req := &commandv1.IssueRuleCommandRequest{
		TenantId: e.tenant.String(), DeviceId: e.device.String(), RuleId: idgen.NewString(), VersionId: idgen.NewString(),
		RequestId: uuid.NewString(), ActionId: idgen.NewString(), RootMid: idgen.NewString(), CausationMid: idgen.NewString(), Hop: 3,
		IssueTime: timestamppb.New(now), ExpireTime: timestamppb.New(now.Add(time.Hour)),
		Grant: &commandv1.RuleCommandGrant{
			AuthorizerId: idgen.NewString(), ProductId: e.product.String(), ModelVersion: 1, ScriptVersion: 1,
			TenantEpoch: 3, PrincipalEpoch: 4, GrantEpoch: max(5, e.rules.grantEpoch.Load()), TargetPolicyRevision: 1, TargetPolicyDigest: policy[:],
			MembershipDigest:    bytes.Repeat([]byte{1}, 32),
			RequiredPermissions: []string{"command:message:send", "data:property:read", "device:device:read", "product:thingModel:read", "rule:rule:publish"},
		},
		Action: &commandv1.IssueRuleCommandRequest_Message{Message: &commandv1.RuleMessage{
			Path: "ctrl/on", Payload: []byte("on"), Qos: new(int32(0)),
		}},
	}
	e.rules.intents.Store(req.GetActionId(), proto.CloneOf(req))
	return req
}

func (e *stack) ruleContext(t *testing.T) context.Context {
	t.Helper()
	p := &principal.Principal{Type: principal.TypeService, ID: "rule"}
	return principal.WithToken(t.Context(), e.ruleSigner.Token(t, p))
}

func TestRuleControl(t *testing.T) {
	e := startStackWithRollout(t, true, 8)
	t.Run("authority", e.ruleAuthority)
	t.Run("offline", e.ruleOffline)
	t.Run("unconfirmed", e.ruleUnknown)
	t.Run("mixedResend", e.ruleMixedResend)
	t.Run("unauthorizedOffline", e.ruleUnauthorizedOffline)
}

func TestRuleControlInternalOnly(t *testing.T) {
	e := startStackWithRollout(t, false, 8)
	req := e.ruleRequest(t)
	ctx := e.ruleContext(t)
	_, err := e.internal.IssueRuleCommand(ctx, req)
	require.True(t, errorx.IsCode(err, errorx.CodePermissionDenied), "%+v", err)
	_, err = e.internal.GetRuleCommand(ctx, &commandv1.GetRuleCommandRequest{
		TenantId: req.GetTenantId(), ActionId: req.GetActionId(),
	})
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	require.Zero(t, e.rules.permits.Load())
	require.Zero(t, e.rules.checks.Load())
	// 同一设备的 P2 用户指令仍按原离线语义受理。
	got, err := e.commands.SetDeviceProperties(e.user(t), e.set())
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, got.GetState())
}

func (e *stack) ruleAuthority(t *testing.T) {
	req := e.ruleRequest(t)
	ctx := e.ruleContext(t)
	get := &commandv1.GetRuleCommandRequest{TenantId: e.tenant.String(), ActionId: req.GetActionId()}
	_, err := e.internal.IssueRuleCommand(e.user(t), req)
	require.True(t, errorx.IsCode(err, errorx.CodePermissionDenied), "%+v", err)
	apigw := e.identity(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"})
	_, err = e.internal.GetRuleCommand(apigw, get)
	require.True(t, errorx.IsCode(err, errorx.CodePermissionDenied))
	_, err = e.commands.SetDeviceProperties(ctx, e.set())
	require.True(t, errorx.IsCode(err, errorx.CodePermissionDenied))
	_, err = e.internal.GetRuleCommand(ctx, get)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	e.rules.disabled.Store(true)
	_, err = e.internal.IssueRuleCommand(ctx, req)
	e.rules.disabled.Store(false)
	require.ErrorIs(t, err, biz.ErrRuleRevoked)
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return written()
	})
	e.connect(t, 150)
	// 反向确认时找不到已提交的真实意图，可信服务身份也不能凭空增加控制动作。
	e.rules.intents.Delete(req.GetActionId())
	rejected, err := e.internal.IssueRuleCommand(ctx, req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_FAILED, rejected.GetState())
	require.Equal(t, biz.ErrRuleRevoked.Reason(), rejected.GetErrorReason())
	req = e.ruleRequest(t)
	e.rules.regression.Store(true)
	rejected, err = e.internal.IssueRuleCommand(ctx, req)
	e.rules.regression.Store(false)
	require.NoError(t, err)
	require.Equal(t, biz.ErrRuleRevoked.Reason(), rejected.GetErrorReason())
	require.Zero(t, calls.Load())
	req = e.ruleRequest(t)
	received, err := e.internal.IssueRuleCommand(ctx, req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, received.GetState())
	require.Equal(t, received.GetRevision(), received.GetTerminalRevision())
	require.NotNil(t, received.GetFinishTime())
	require.NotNil(t, received.GetCreateTime())
	require.NotNil(t, received.GetSentTime())
	require.Nil(t, received.GetDeliveredTime())
	require.False(t, received.GetAnswered())
	require.EqualValues(t, 1, received.GetAttempts())
	require.False(t, received.GetDeliveryUnconfirmed())
	repeated, err := e.internal.IssueRuleCommand(ctx, req)
	require.NoError(t, err)
	require.Equal(t, received.GetCommandMid(), repeated.GetCommandMid())
	req.GetMessage().Payload = []byte("off")
	_, err = e.internal.IssueRuleCommand(ctx, req)
	require.ErrorIs(t, err, biz.ErrConflict)
	require.Equal(t, int32(1), calls.Load())
}

func (e *stack) ruleOffline(t *testing.T) {
	ctx := e.ruleContext(t)
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return written()
	})
	req := e.ruleRequest(t)
	c, err := e.internal.IssueRuleCommand(ctx, req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, c.GetState())
	require.NotNil(t, c.GetCreateTime())
	require.Nil(t, c.GetSentTime())
	require.Zero(t, c.GetAttempts())
	require.False(t, c.GetDeliveryUnconfirmed())
	e.rules.revoked.Store(true)
	t.Cleanup(func() { e.rules.revoked.Store(false) })
	const epoch = 151
	e.connect(t, epoch)
	require.NoError(t, e.event(ctx, mq.EventTypeStatus, mq.CETypeStatusChanged, &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
		Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
			Epoch: epoch, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE,
		}},
	}))
	trigger := e.scheduler.findVersion(t, biz.TimerResend, e.device.String(), epoch)
	e.fired(t, trigger)
	e.wait(t, "commands/"+c.GetCommandMid(), commandv1.Command_STATE_FAILED)
	current, err := e.internal.GetRuleCommand(ctx, &commandv1.GetRuleCommandRequest{
		TenantId: e.tenant.String(), ActionId: req.GetActionId(),
	})
	require.NoError(t, err)
	require.Equal(t, c.GetCommandMid(), current.GetCommandMid())
	require.Equal(t, biz.ErrRuleRevoked.Reason(), current.GetErrorReason())
	require.True(t, proto.Equal(c.GetCreateTime(), current.GetCreateTime()))
	require.Nil(t, current.GetSentTime())
	require.Nil(t, current.GetDeliveredTime())
	require.Zero(t, current.GetAttempts())
	require.False(t, current.GetDeliveryUnconfirmed())
	require.NotNil(t, current.TerminalRevision)
	require.Zero(t, calls.Load())

	// 角色归还后，只允许以新授权创建的新动作。旧请求即使重投上线提示也不能复活。
	e.rules.revoked.Store(false)
	next := e.ruleRequest(t)
	next.Grant.AuthorizerId = req.GetGrant().GetAuthorizerId()
	require.Greater(t, next.GetGrant().GetGrantEpoch(), req.GetGrant().GetGrantEpoch())
	e.rules.intents.Store(next.GetActionId(), proto.CloneOf(next))
	fresh, err := e.internal.IssueRuleCommand(ctx, next)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, fresh.GetState())
	replay, err := e.internal.IssueRuleCommand(ctx, req)
	require.NoError(t, err)
	require.Equal(t, current.GetCommandMid(), replay.GetCommandMid())
	require.Equal(t, current.GetTerminalRevision(), replay.GetTerminalRevision())
	require.Equal(t, commandv1.Command_STATE_FAILED, replay.GetState())
	require.Equal(t, int32(1), calls.Load())
}

func (e *stack) ruleUnknown(t *testing.T) {
	ctx := e.ruleContext(t)
	const epoch = 152
	e.connect(t, epoch)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	e.serve(t, node, func(ctx context.Context, _ *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		calls.Add(1)
		select {
		case <-ctx.Done():
		case <-release:
		}
		return written()
	})
	req := e.ruleRequest(t)
	c, err := e.internal.IssueRuleCommand(ctx, req)
	unblock()
	require.NoError(t, err)
	require.True(t, c.GetDeliveryUnconfirmed())
	require.Nil(t, c.TerminalRevision)
	repeated, err := e.internal.IssueRuleCommand(ctx, req)
	require.NoError(t, err)
	require.Equal(t, c.GetCommandMid(), repeated.GetCommandMid())
	require.True(t, repeated.GetDeliveryUnconfirmed())
	get := &commandv1.GetRuleCommandRequest{TenantId: req.GetTenantId(), ActionId: req.GetActionId()}
	current, err := e.internal.GetRuleCommand(ctx, get)
	require.NoError(t, err)
	require.True(t, current.GetDeliveryUnconfirmed())
	require.Equal(t, c.GetRevision(), current.GetRevision())
	require.Equal(t, int32(1), calls.Load())
	require.NoError(t, e.event(ctx, mq.EventTypeDelivery, mq.CETypeCommandDelivered, &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY,
		Payload: &eventv1.DeviceEvent_Delivery{Delivery: &eventv1.CommandDelivery{
			CommandMid: c.GetCommandMid(), Epoch: epoch, Node: node, ConnectionId: "lamp#1", Qos: 1,
		}},
	}))
	e.wait(t, "commands/"+c.GetCommandMid(), commandv1.Command_STATE_SUCCEEDED)
	confirmed, err := e.internal.GetRuleCommand(ctx, get)
	require.NoError(t, err)
	require.False(t, confirmed.GetDeliveryUnconfirmed())
	require.Equal(t, c.GetCommandMid(), confirmed.GetCommandMid())
	require.Equal(t, confirmed.GetRevision(), confirmed.GetTerminalRevision())
	require.Equal(t, int32(1), calls.Load())
}

func (e *stack) queueMessage(t *testing.T) string {
	t.Helper()
	got, err := e.commands.SendDeviceMessage(e.user(t), &commandv1.SendDeviceMessageRequest{
		Device: "devices/" + e.device.String(), Path: "ctrl/on", Qos: new(int32(0)), Payload: []byte("p2"),
	})
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, got.GetState())
	return strings.TrimPrefix(got.GetName(), "commands/")
}

func (e *stack) ruleUnauthorizedOffline(t *testing.T) {
	ctx := e.ruleContext(t)
	key := "iot:cq:" + idgen.Compact(e.tenant) + ":{" + idgen.Compact(e.device) + "}"
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return written()
	})
	mids := make([]string, 0, 8)
	for range 8 {
		mids = append(mids, e.queueMessage(t))
	}
	before, err := e.vk.ZRange(ctx, key, 0, -1).Result()
	require.NoError(t, err)
	require.Len(t, before, len(mids))
	for _, missing := range []bool{true, false} {
		req := e.ruleRequest(t)
		if missing {
			e.rules.intents.Delete(req.GetActionId())
		} else {
			e.rules.revoked.Store(true)
		}
		rejected, err := e.internal.IssueRuleCommand(ctx, req)
		e.rules.revoked.Store(false)
		require.NoError(t, err)
		require.Equal(t, commandv1.Command_STATE_FAILED, rejected.GetState())
		require.Equal(t, biz.ErrRuleRevoked.Reason(), rejected.GetErrorReason())
		after, err := e.vk.ZRange(ctx, key, 0, -1).Result()
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
	for _, mid := range mids {
		got, err := e.commands.GetCommand(e.user(t), &commandv1.GetCommandRequest{Name: "commands/" + mid})
		require.NoError(t, err)
		require.Equal(t, commandv1.Command_STATE_QUEUED, got.GetState())
	}
	require.Zero(t, calls.Load())
}

func (e *stack) ruleMixedResend(t *testing.T) {
	ctx := e.ruleContext(t)
	mids := make([]string, 0, 8)
	var denied string
	for i := range 8 {
		if i%2 == 1 {
			mids = append(mids, e.queueMessage(t))
			continue
		}
		req := e.ruleRequest(t)
		got, err := e.internal.IssueRuleCommand(ctx, req)
		require.NoError(t, err)
		require.Equal(t, commandv1.Command_STATE_QUEUED, got.GetState())
		if i == 6 {
			denied = got.GetCommandMid()
			e.rules.intents.Delete(req.GetActionId())
			continue
		}
		mids = append(mids, got.GetCommandMid())
	}
	type observation struct {
		mid string
		at  time.Time
	}
	received := make(chan observation, 10)
	e.serve(t, node, func(_ context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		received <- observation{msg.GetMid(), clock.Real().Now()}
		return written()
	})
	const epoch = 153
	e.connect(t, epoch)
	require.NoError(t, e.event(ctx, mq.EventTypeStatus, mq.CETypeStatusChanged, &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
		Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
			Epoch: epoch, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE,
		}},
	}))
	trigger := e.scheduler.findVersion(t, biz.TimerResend, e.device.String(), epoch)
	for range 2 {
		e.fired(t, trigger)
	}
	var times []time.Time
	for i, mid := range mids {
		select {
		case got := <-received:
			require.Equal(t, mid, got.mid, "第 %d 条补发", i+1)
			if i >= 5 {
				require.GreaterOrEqual(t, got.at.Sub(times[i-5]), time.Second)
			}
			times = append(times, got.at)
		case <-time.After(12 * time.Second):
			t.Fatalf("缺少第 %d 条补发", i+1)
		}
	}
	e.wait(t, "commands/"+denied, commandv1.Command_STATE_FAILED)
	e.wait(t, "commands/"+mids[len(mids)-1], commandv1.Command_STATE_SUCCEEDED)
	require.Empty(t, received)
}
