//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func commandFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	x.device()
	b := &x.cat.b
	b.Grant.Permissions = commandPermissions("command:property:set")
	old := x.db.Targets
	x.db.Targets = target(b.TenantID, b.ProductID, "set", "speed")
	t.Cleanup(func() { x.db.Targets = old })
	n := re.Node{ID: "set", Version: 1, Action: &re.Action{
		Kind: re.SetProperty, Method: "speed", Target: "current",
		Inputs: []re.Assignment{{Key: "speed", Type: re.Int, Literal: &re.Value{Type: re.Int, Int: 42}}},
	}}
	x.compile(t, definition(n))
	r := x.request()
	r.DeviceID, r.ProductID = b.DeviceID, b.ProductID
	result, err := x.engine.Run(ctx, r)
	require.NoError(t, err)
	a := x.claim(t, "COMMAND")
	require.Empty(t, a.PreparationFailure)
	require.NotEmpty(t, a.Wire)
	cli := &commandService{reply: &commandv1.IssueRuleCommandResponse{
		State: commandv1.Command_STATE_QUEUED, Revision: 1, DeviceId: b.DeviceID, VersionId: b.VersionID,
		CommandMid: uid(),
	}}
	x.engine.Remote = &Remote{Command: cli, Clock: x.clk}
	_, err = x.engine.AuthorizeCommandDispatch(ctx, x.tenant, a.View.ID, b.DeviceID, b.VersionID, a.RequestHash)
	require.Error(t, err)
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.NotNil(t, cli.request)
	got, err := x.engine.AuthorizeCommandDispatch(ctx, x.tenant, a.View.ID, b.DeviceID, b.VersionID, a.RequestHash)
	require.NoError(t, err)
	require.Equal(t, b.ProductID, got.ProductID)
	require.Equal(t, int64(6), got.TargetPolicyRevision)
	x.clk.Advance(time.Second)
	cmd := cli.reply.GetCommandMid()

	outcome := func(rev int64) wf.Input {
		mid := uid()
		return wf.Input{
			Consumer: "rule-eval", Digest: sha256.Sum256([]byte(mid)), ObjectType: "DEVICE",
			Command: &wf.CommandFact{
				ActionID: a.View.ID, ID: cmd, Creator: "system:rule", CreatedAt: a.View.CreatedAt,
				SentAt: a.View.CreatedAt, FinishedAt: x.db.now(), Answered: true, Attempts: 1,
			},
			Envelope: re.Envelope{
				TenantID: x.tenant, DeviceID: b.DeviceID, ProductID: b.ProductID, ObjectID: b.DeviceID,
				Source: re.Command,
				State:  wf.Succeeded, Method: "speed", DeliveryUnconfirmed: new(false), Revision: rev,
				TerminalRevision: 2,
				EventTime:        x.db.now(), ReceiveTime: x.db.now(), MID: mid, RootMID: a.Dispatch.RootMID,
				CausationMID: a.Dispatch.CausationMID, Hop: int(a.Dispatch.Hop),
			},
		}
	}
	invalid := outcome(2)
	invalid.Envelope.RootMID = uid()
	_, err = x.engine.Process(ctx, invalid)
	require.Error(t, err)
	// 终态补记先到，原版随后，最后一份原版重投。独立触发只登记一次。
	_, err = x.engine.Process(ctx, outcome(3))
	require.NoError(t, err)
	original := outcome(2)
	_, err = x.engine.Process(ctx, original)
	require.NoError(t, err)
	original.Redelivered = true
	repeated, err := x.engine.Process(ctx, original)
	require.NoError(t, err)
	require.True(t, repeated.Duplicate)
	var status string
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw("SELECT disposition FROM rule_command_terminal WHERE tenant_id=? AND command_mid=?",
			x.tenant, cmd).Scan(&status))
	}))
	require.Equal(t, "EVALUATED", status)
	require.NoError(t, x.engine.Deliver(ctx, x.claim(t, "RECEIPT")))
	require.Equal(t, wf.Succeeded, x.execution(t, result.ID).Status)
	view, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, view.View.Status)
	require.Equal(t, int64(3), view.View.DownstreamRevision)
}
