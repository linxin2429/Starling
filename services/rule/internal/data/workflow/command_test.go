package workflow

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"
	"uuid"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func testID() string      { return idgen.New().String() }
func baseTime() time.Time { return time.Date(2026, time.May, 9, 15, 0, 0, 0, time.UTC) }
func target(tenant, product, kind, identifier string) rulecommand.Targets {
	return rulecommand.Targets{Revision: 6, Entries: []rulecommand.Target{{
		TenantID: tenant, ProductID: product, Kind: kind, Identifier: identifier, Risk: "normal",
		ModelVersion: 1, ScriptVersion: 1, EvidenceSHA256: strings.Repeat("a", 64),
	}}}
}

func commandPermissions(permission string) []string {
	return []string{
		permission, "device:device:read", "product:thingModel:read", "rule:rule:publish",
		"device:device:read",
	}
}

func fixtureAction(kind re.ActionKind) wf.Action {
	now := baseTime()
	device, action := testID(), testID()
	return wf.Action{
		ModelVersion: 1, ScriptVersion: 1,
		Dispatch: wf.Dispatch{
			TenantID: testID(), ActionID: action, RuleID: testID(), VersionID: testID(),
			RequestID: uuid.NewV4().String(),
			ProductID: testID(), DeviceID: device, DestinationID: device, MembershipSegmentID: testID(),
			RootMID: testID(), CausationMID: testID(), Hop: 1, Deadline: now.Add(time.Hour), NodeID: "node",
			Grant: wf.Grant{
				ID: testID(), AuthorizerID: testID(), TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1,
				Permissions: commandPermissions("command:property:set"),
			},
		},
		Intent: re.Intent{Kind: kind, Inputs: map[string]re.Value{"speed": {Type: re.Int, Int: 42}}},
		View:   wf.ActionView{ID: action, CreatedAt: now, Status: wf.Ready},
	}
}

type commandService struct {
	commandv1.InternalServiceClient
	issueDeadline, lookupDeadline time.Time
	request                       *commandv1.IssueRuleCommandRequest
	reply                         *commandv1.IssueRuleCommandResponse
	lookup                        *commandv1.GetRuleCommandResponse
}

func (c *commandService) IssueRuleCommand(
	ctx context.Context, r *commandv1.IssueRuleCommandRequest, _ ...grpc.CallOption,
) (*commandv1.IssueRuleCommandResponse, error) {
	c.issueDeadline, _ = ctx.Deadline()
	c.request = r
	return c.reply, nil
}

func (c *commandService) GetRuleCommand(
	ctx context.Context, _ *commandv1.GetRuleCommandRequest, _ ...grpc.CallOption,
) (*commandv1.GetRuleCommandResponse, error) {
	c.lookupDeadline, _ = ctx.Deadline()
	return c.lookup, nil
}

func TestCommandWire(t *testing.T) {
	cases := []struct {
		kind                         re.ActionKind
		name, identifier, permission string
	}{
		{re.SetProperty, "set", "speed", "command:property:set"},
		{re.InvokeService, "invoke", "cool", "command:service:invoke"},
		{re.PublishTopic, "message", "control/start", "command:message:send"},
		{re.M2M, "message", "control/start", "command:message:send"},
	}
	for _, tc := range cases {
		t.Run(tc.name+string(tc.kind), func(t *testing.T) {
			a := fixtureAction(tc.kind)
			d := &a.Dispatch
			d.Grant.Permissions = commandPermissions(tc.permission)
			a.Intent.Method = tc.identifier
			payload, err := wf.MarshalValues(a.Intent.Inputs)
			require.NoError(t, err)
			d.Payload = payload
			ts := target(d.TenantID, d.ProductID, tc.name, tc.identifier)
			require.NoError(t, freezeCommand(&a, ts))
			var req commandv1.IssueRuleCommandRequest
			require.NoError(t, proto.Unmarshal(a.Wire, &req))
			require.NoError(t, protovalidate.Validate(&req))
			require.Len(t, req.GetGrant().GetRequiredPermissions(), 4)
			h, err := rulecommand.Digest(&req)
			require.NoError(t, err)
			require.Equal(t, h[:], a.RequestHash)
			cli := &commandService{reply: &commandv1.IssueRuleCommandResponse{
				State: commandv1.Command_STATE_QUEUED, Revision: 1, DeviceId: d.DestinationID,
				VersionId: d.VersionID, CommandMid: testID(),
			}}
			remote := &Remote{Command: cli, Clock: clock.NewFake(baseTime())}
			got, err := remote.Issue(t.Context(), a)
			require.NoError(t, err)
			require.Equal(t, wf.Accepted, got.Status)
			require.True(t, proto.Equal(&req, cli.request))

			cli.lookup = &commandv1.GetRuleCommandResponse{
				CommandMid: got.DownstreamID,
				DeviceId:   d.DestinationID, VersionId: d.VersionID, State: commandv1.Command_STATE_SUCCEEDED,
				Revision: 3, TerminalRevision: new(int64(2)), FinishTime: timestamppb.New(baseTime()),
				CreateTime: timestamppb.New(baseTime()), Answered: true,
			}
			got, err = remote.Lookup(t.Context(), a)
			require.NoError(t, err)
			require.Equal(t, wf.Succeeded, got.Status)
			cli.lookup.DeliveryUnconfirmed = true
			got, err = remote.Lookup(t.Context(), a)
			require.NoError(t, err)
			require.Equal(t, wf.Unknown, got.Status)
			cli.lookup.DeviceId = testID()
			_, err = remote.Lookup(t.Context(), a)
			require.Error(t, err)
		})
	}
}

func TestCommandTargets(t *testing.T) {
	a := fixtureAction(re.SetProperty)
	a.Dispatch.MembershipSegmentID = ""
	_, err := commandSelection(&a)
	require.Error(t, err)
	m := wf.Member{
		DeviceID: a.Dispatch.DestinationID, Role: "TARGET", ProductID: testID(),
		MembershipSegmentID: testID(), ModelVersion: 3, ScriptVersion: 2,
	}
	a.Dispatch.Members = []wf.Member{m}
	sel, err := commandSelection(&a)
	require.NoError(t, err)
	require.Equal(t, m.ProductID, sel.ProductID)
	require.Error(t, freezeCommand(&a, rulecommand.Targets{}))
	data, err := commandValues(map[string]re.Value{
		"i": {Type: re.Int, Int: math.MaxInt64}, "s": {Type: re.Text, Text: "on"},
		"f": {Type: re.Double, Double: 3.2}, "b": {Type: re.Bool, Bool: true},
	})
	require.NoError(t, err)
	require.Equal(t, "9223372036854775807", data.GetFields()["i"].GetStringValue())
	a.Intent.Kind = re.M2M
	req := new(commandv1.IssueRuleCommandRequest)
	require.NoError(t, commandBody(req, &a, time.Minute, true))
	require.Contains(t, string(req.GetMessage().GetPayload()), a.View.ID)
	a.Intent.Inputs["action_id"] = re.Value{Type: re.Text, Text: testID()}
	require.Error(t, commandBody(req, &a, time.Minute, true))
}

func TestDispatchClipsDeadlineAndQueriesAfterExpiry(t *testing.T) {
	ctx := t.Context()
	a := fixtureAction(re.SetProperty)
	a.Intent.Method = "speed"
	d := &a.Dispatch
	require.NoError(t, freezeCommand(&a, target(d.TenantID, d.ProductID, "set", "speed")))
	cmd := testID()
	cli := &commandService{
		reply: &commandv1.IssueRuleCommandResponse{
			CommandMid: cmd, State: commandv1.Command_STATE_QUEUED,
			Revision: 1, VersionId: d.VersionID, DeviceId: d.DeviceID,
		},
		lookup: &commandv1.GetRuleCommandResponse{
			CommandMid: cmd, State: commandv1.Command_STATE_QUEUED,
			Revision: 1, VersionId: d.VersionID, DeviceId: d.DeviceID,
		},
	}
	remote := &Remote{Command: cli, Clock: clock.NewFake(baseTime())}
	parent, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	limit, ok := parent.Deadline()
	require.True(t, ok)
	_, err := remote.Issue(parent, a)
	require.NoError(t, err)
	require.True(t, cli.issueDeadline.Equal(limit))
	d.Deadline = baseTime().Add(100 * time.Millisecond)
	_, err = remote.Issue(ctx, a)
	require.NoError(t, err)
	now := clock.Real().Now()
	require.False(t, cli.issueDeadline.After(now.Add(100*time.Millisecond)))
	d.Deadline = baseTime()
	cli.request = nil
	_, err = remote.Issue(ctx, a)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, cli.request)
	_, err = remote.Lookup(ctx, a)
	require.NoError(t, err)
	require.True(t, cli.lookupDeadline.After(now))
	require.False(t, cli.lookupDeadline.After(clock.Real().Now().Add(time.Second)))
}

func TestInvokeUsesFrozenServiceMode(t *testing.T) {
	for _, syncCall := range []bool{true, false} {
		a := fixtureAction(re.InvokeService)
		a.Synchronous = new(syncCall)
		a.Intent.Method = "cool"
		d := &a.Dispatch
		d.Grant.Permissions = commandPermissions("command:service:invoke")
		require.NoError(t, freezeCommand(&a, target(d.TenantID, d.ProductID, "invoke", "cool")))
		var req commandv1.IssueRuleCommandRequest
		require.NoError(t, proto.Unmarshal(a.Wire, &req))
		invoke := req.GetInvoke()
		require.NotNil(t, invoke)
		minimum := 10 * time.Second
		if syncCall {
			minimum = 6 * time.Second
			require.Equal(t, 5*time.Second, invoke.GetTimeout().AsDuration())
			require.Nil(t, invoke.GetTtl())
		} else {
			require.Equal(t, time.Hour, invoke.GetTtl().AsDuration())
			require.Nil(t, invoke.GetTimeout())
		}
		d.Deadline = baseTime().Add(minimum)
		require.True(t, a.CommandWindowOpen(baseTime()))
		require.False(t, a.CommandWindowOpen(baseTime().Add(time.Millisecond)))
	}
}
