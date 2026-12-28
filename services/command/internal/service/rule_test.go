package service

import (
	"bytes"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func TestRuleInputCanonicalAction(t *testing.T) {
	ctx, service, _, clk := setup(t)
	g := &commandv1.RuleCommandGrant{
		AuthorizerId: idgen.NewString(), ProductId: idgen.NewString(),
		TenantEpoch: 1, PrincipalEpoch: 2, GrantEpoch: 3, TargetPolicyRevision: 4,
		TargetPolicyDigest: bytes.Repeat([]byte{5}, 32), MembershipDigest: bytes.Repeat([]byte{6}, 32),
		RequiredPermissions: []string{"command:property:set", "device:device:read", "product:thingModel:read", "rule:rule:publish"},
		ModelVersion:        7, ScriptVersion: 8,
	}
	req := &commandv1.IssueRuleCommandRequest{
		TenantId: idgen.NewString(), RuleId: idgen.NewString(), VersionId: idgen.NewString(), ActionId: idgen.NewString(),
		RequestId: uuid.NewString(), DeviceId: idgen.NewString(), Grant: g, Hop: 8,
		IssueTime: timestamppb.New(clk.Now()), ExpireTime: timestamppb.New(clk.Now().Add(time.Minute)),
		RootMid: idgen.NewString(), CausationMid: idgen.NewString(),
	}
	props, err := structpb.NewStruct(map[string]any{"light": true, "speed": "9007199254740993"})
	require.NoError(t, err)
	req.Action = &commandv1.IssueRuleCommandRequest_Set{Set: &commandv1.RuleSet{
		Properties: props, Ttl: durationpb.New(time.Minute),
	}}
	in, err := ruleInput(req)
	require.NoError(t, err)
	hash, err := rulecommand.Digest(req)
	require.NoError(t, err)
	require.Equal(t, biz.Set, in.Kind)
	require.Equal(t, time.Minute, in.TTL)
	require.Equal(t, `"9007199254740993"`, string(in.Properties["speed"]))
	require.Equal(t, hash, in.Hash)
	require.Equal(t, req.GetActionId(), in.Action.ActionID.String())
	require.Equal(t, g.GetMembershipDigest(), in.Action.Grant.MembershipDigest[:])
	require.Equal(t, g.GetTargetPolicyDigest(), in.Action.Grant.TargetPolicyDigest[:])
	_, err = service.IssueRuleCommand(ctx, req)
	require.ErrorIs(t, err, biz.ErrDenied)
	g.RequiredPermissions[0] = "command:service:invoke"
	req.Action = &commandv1.IssueRuleCommandRequest_Invoke{Invoke: &commandv1.RuleInvoke{
		ServiceId: "motor", Timeout: durationpb.New(30 * time.Second), Params: props,
	}}
	in, err = ruleInput(req)
	require.NoError(t, err)
	require.NotEqual(t, hash, in.Hash)
	require.Equal(t, biz.Invoke, in.Kind)
	require.Equal(t, 30*time.Second, in.Timeout)
	require.Equal(t, "motor", in.ServiceID)
	require.JSONEq(t, `{"light":true,"speed":"9007199254740993"}`, string(in.Params))
	props.Fields["light"] = structpb.NewNumberValue(math.NaN())
	_, err = service.IssueRuleCommand(ctx, req)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	_, err = setProperties(props)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	_, err = invokeParams(props)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
}

func TestRuleGetRequiresTenantAndAction(t *testing.T) {
	ctx, s, _, _ := setup(t)
	for _, req := range []*commandv1.GetRuleCommandRequest{
		{ActionId: idgen.NewString()},
		{TenantId: idgen.NewString(), ActionId: uuid.Nil.String()},
	} {
		_, err := s.GetRuleCommand(ctx, req)
		require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	}
}

func TestRuleWriteEvidence(t *testing.T) {
	t.Parallel()
	now := time.Unix(1790000000, 0).UTC()
	c := biz.Command{
		Ref:   biz.Ref{TenantID: idgen.New(), DeviceID: idgen.New(), ID: idgen.NewV7At(now)},
		State: biz.Failed, Revision: 5, TerminalRevision: 4, CreatedAt: now, FinishedAt: now.Add(5 * time.Second),
		Rule: &biz.RuleAction{VersionID: idgen.New(), State: biz.RuleUnknown}, Attempts: 1,
	}
	unconfirmed := ruleSnapshot(c)
	require.True(t, unconfirmed.GetDeliveryUnconfirmed())
	require.False(t, unconfirmed.GetAnswered())
	require.Nil(t, unconfirmed.GetSentTime())
	require.Nil(t, unconfirmed.GetDeliveredTime())
	require.Equal(t, now, unconfirmed.GetCreateTime().AsTime())
	require.EqualValues(t, 1, unconfirmed.GetAttempts())
	c.RepliedAt = now.Add(6 * time.Second)
	require.False(t, ruleSnapshot(c).GetAnswered(), "非零应答码与事件保持同一口径")
	c.ReplyCode = 500
	c.Rule.State = biz.RuleWritten
	replied := ruleSnapshot(c)
	require.True(t, replied.GetAnswered())
	require.False(t, replied.GetDeliveryUnconfirmed())
	require.Equal(t, unconfirmed.GetTerminalRevision(), replied.GetTerminalRevision())
	c.SentAt, c.DeliveredAt = now.Add(time.Second), now.Add(2*time.Second)
	delivered := ruleSnapshot(c)
	require.Equal(t, c.SentAt, delivered.GetSentTime().AsTime())
	require.Equal(t, c.DeliveredAt, delivered.GetDeliveredTime().AsTime())
	require.Equal(t, c.FinishedAt, delivered.GetFinishTime().AsTime())
}
