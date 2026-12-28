//go:build integration

package workflow

import (
	"context"
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

type decisionEffects struct {
	Inbox, Inputs, Heads, States, Executions, Branches, Actions, Notifications, Requests int
}

func (c *decisionCase) effects(t *testing.T, x *rig) decisionEffects {
	t.Helper()
	var s decisionEffects
	err := x.db.transaction(t.Context(), c.Tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`WITH src AS (SELECT ?::uuid AS tenant, ?::uuid AS mid)
 SELECT
 (SELECT count(1) FROM mq_inbox WHERE consumer='rule-eval' AND mid=src.mid) AS inbox,
 (SELECT count(1) FROM rule_input WHERE tenant_id=src.tenant) AS inputs,
 (SELECT count(1) FROM rule_state_head WHERE tenant_id=src.tenant) AS heads,
 (SELECT count(1) FROM rule_state WHERE tenant_id=src.tenant) AS states,
 (SELECT count(1) FROM rule_execution WHERE tenant_id=src.tenant) AS executions,
 (SELECT count(1) FROM rule_branch WHERE tenant_id=src.tenant) AS branches,
 (SELECT count(1) FROM rule_action WHERE tenant_id=src.tenant) AS actions,
 (SELECT count(1) FROM rule_notification WHERE tenant_id=src.tenant) AS notifications,
 (SELECT count(1) FROM mq_outbox WHERE tenant_id=src.tenant AND ce_type=?) AS requests
 FROM src`, c.Tenant, c.MID, mq.CETypeNotificationRequested).Scan(&s))
	})
	require.NoError(t, err)
	return s
}

func (c *decisionCase) atPoint(t *testing.T, x *rig, p decisionProof, seq uint64) {
	t.Helper()
	require.True(t, p.Staged, "子进程未成功写入决定，证明 %+v", p)
	require.Equal(t, c.MID, p.MID)
	require.Equal(t, seq, p.Sequence)
	require.NotZero(t, p.Backend)
	require.Equal(t, int64(1), p.Revision)
	require.Equal(t, int64(42), p.Frozen)
	require.NotEmpty(t, p.IDs.Command)
	require.NotEmpty(t, p.IDs.Request)
	require.NotEmpty(t, p.IDs.Message)
	require.NotEmpty(t, p.IDs.Notification)
	require.Equal(t, c.Phase == decisionTimeout, p.Timeout)
	require.Equal(t, c.Phase == decisionTimeout, p.ClientError, p.Reason)
	require.Equal(t, c.Phase == decisionUnacked, p.Committed)
	if c.Phase == decisionBefore {
		var open bool
		require.NoError(t, x.db.DB.Conn(t.Context()).Raw(`
 SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=? AND backend_xid IS NOT NULL
 AND state='idle in transaction')`, p.Backend).Row().Scan(&open))
		require.True(t, open)
		require.Zero(t, c.effects(t, x))
		return
	}
	// 客户端超时不是提交结论。另一连接必须先看到完整动作集合，才能认定已命中该断点。
	require.Equal(t, p.IDs, c.persisted(t, x, 42))
}

func (c *decisionCase) afterExit(t *testing.T, x *rig, p decisionProof) {
	t.Helper()
	require.Eventually(t, func() bool {
		var detached bool
		err := x.db.DB.Conn(t.Context()).Raw("SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=?)",
			p.Backend).Row().Scan(&detached)
		return err == nil && detached
	}, 5*time.Second, 20*time.Millisecond)
	if c.Phase == decisionBefore {
		require.Zero(t, c.effects(t, x))
		return
	}
	require.Equal(t, p.IDs, c.persisted(t, x, 42))
}

func (c *decisionCase) persisted(t *testing.T, x *rig, reading int64) decisionIDs {
	t.Helper()
	require.Equal(t, decisionEffects{
		Inbox: 1, Inputs: 1, Heads: 1, States: 1, Executions: 2, Branches: 2, Actions: 2, Notifications: 1, Requests: 1,
	}, c.effects(t, x))
	var data struct {
		InputID, SetExecution, SendExecution, Command, Message, Request, Notification string
		Frame, Payload, Candidates, DecisionDigest                                    []byte
	}
	err := x.db.transaction(t.Context(), c.Tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`
 SELECT i.id AS input_id,i.frame_cipher AS frame,i.candidates,i.decision_digest,
 a.id AS set_execution,b.id AS send_execution,
 c.id AS command,c.request_id AS request,n.id AS message,r.id AS notification,o.payload
 FROM rule_input i
 JOIN rule_execution a ON a.tenant_id=i.tenant_id AND a.input_id=i.id AND a.binding_id=?
 JOIN rule_execution b ON b.tenant_id=i.tenant_id AND b.input_id=i.id AND b.binding_id=?
 JOIN rule_action c ON c.tenant_id=i.tenant_id AND c.execution_id=a.id AND c.kind='SET_PROPERTY'
 JOIN rule_action n ON n.tenant_id=i.tenant_id AND n.execution_id=b.id AND n.kind='NOTIFY'
 JOIN rule_notification r ON r.tenant_id=i.tenant_id AND r.action_id=n.id
 JOIN mq_outbox o ON o.tenant_id=i.tenant_id AND o.id=r.outbox_id AND o.id=n.id
 WHERE i.tenant_id=? AND i.consumer='rule-eval' AND i.input_mid=? AND a.state_revision=1`,
			c.Command.Binding, c.Notice.Binding, c.Tenant, c.MID).Scan(&data))
	})
	require.NoError(t, err)
	var manifest []selection
	require.NoError(t, json.Unmarshal(data.Candidates, &manifest))
	require.ElementsMatch(t, []selection{
		{
			BindingID: c.Command.Binding, VersionID: c.Command.Version, Revision: 1, ExecutionID: data.SetExecution,
			Actions: []string{data.Command},
		},
		{
			BindingID: c.Notice.Binding, VersionID: c.Notice.Version, Revision: 1, ExecutionID: data.SendExecution,
			Actions: []string{data.Message},
		},
	}, manifest)
	digest, err := checksum(manifest)
	require.NoError(t, err)
	require.Equal(t, data.DecisionDigest, digest[:])
	plain, err := x.db.open(t.Context(), aad(c.Tenant, "rule_input", "frame", data.InputID), data.Frame)
	require.NoError(t, err)
	var frozen frozenInput
	require.NoError(t, json.Unmarshal(plain, &frozen))
	value := frozen.Frames[c.Notice.Binding].Latest[c.Other]["rpm"]
	require.Equal(t, reading, value.Value.Int)
	require.True(t, value.Proven)
	cp := x.checkpoint(t)
	require.True(t, cp.Found)
	require.True(t, cp.Snapshot.Active)
	require.Equal(t, int64(1), cp.Snapshot.Revision)

	var notice eventv1.NotificationRequested
	require.NoError(t, proto.Unmarshal(data.Payload, &notice))
	require.Equal(t, data.Notification, notice.GetNotificationId())
	require.Equal(t, data.Message, notice.GetActionId())
	require.Equal(t, data.Message, notice.GetBusinessKey())
	require.Equal(t, c.Route, notice.GetRouteId())
	require.Len(t, notice.GetVariables(), 1)
	require.Equal(t, reading, notice.GetVariables()[0].GetIntegerValue())
	command, err := x.db.Action(t.Context(), c.Tenant, data.Command)
	require.NoError(t, err)
	require.Empty(t, command.PreparationFailure)
	var request commandv1.IssueRuleCommandRequest
	require.NoError(t, proto.Unmarshal(command.Wire, &request))
	require.Equal(t, data.Command, request.GetActionId())
	require.Equal(t, data.Request, request.GetRequestId())
	require.Equal(t, c.Source, request.GetDeviceId())
	require.Equal(t, c.MID, request.GetCausationMid())
	require.Equal(t, float64(42), request.GetSet().GetProperties().GetFields()["speed"].GetNumberValue())
	return decisionIDs{
		SetExecution: data.SetExecution, SendExecution: data.SendExecution, Command: data.Command,
		Message: data.Message, Request: data.Request, Notification: data.Notification,
	}
}

// 在本地回执夹具记录真实派发次数，禁用外部命令端点。
type decisionEndpoint struct {
	commandService
	calls int
}

func (e *decisionEndpoint) IssueRuleCommand(
	ctx context.Context, r *commandv1.IssueRuleCommandRequest, opts ...grpc.CallOption,
) (*commandv1.IssueRuleCommandResponse, error) {
	e.calls++
	return e.commandService.IssueRuleCommand(ctx, r, opts...)
}

func (c *decisionCase) dispatch(t *testing.T, x *rig, ids decisionIDs) *decisionEndpoint {
	t.Helper()
	e := &decisionEndpoint{}
	e.reply = &commandv1.IssueRuleCommandResponse{
		State: commandv1.Command_STATE_QUEUED, Revision: 1, DeviceId: c.Source, VersionId: c.Command.Version,
		CommandMid: uid(),
	}
	x.engine.Remote = &Remote{Command: e, Clock: x.clk}
	action := x.claim(t, "COMMAND")
	require.Equal(t, ids.Command, action.View.ID)
	require.NoError(t, x.engine.Deliver(t.Context(), action))
	e.check(t, x, ids)
	return e
}

func (e *decisionEndpoint) check(t *testing.T, x *rig, ids decisionIDs) {
	t.Helper()
	require.Equal(t, 1, e.calls)
	require.Equal(t, ids.Request, e.request.GetRequestId())
	saved, err := x.db.Action(t.Context(), x.tenant, ids.Command)
	require.NoError(t, err)
	require.Equal(t, e.reply.GetCommandMid(), saved.View.DownstreamID)
}

func (c *decisionCase) reconcile(t *testing.T, x *rig, proof decisionProof, o decisionObservation, e *decisionEndpoint) {
	t.Helper()
	reading := int64(42)
	if c.Phase == decisionBefore {
		reading = 73
	}
	ids := c.persisted(t, x, reading)
	if c.Phase != decisionBefore {
		require.Equal(t, proof.IDs, ids)
		e.check(t, x, ids)
	} else {
		e = c.dispatch(t, x, ids)
	}
	require.ElementsMatch(t, []string{ids.SetExecution, ids.SendExecution},
		[]string{o.result.Executions[0].ID, o.result.Executions[1].ID})

	// 再重放一次，核对即使最新值又变化，冻结的命令和通知仍然不动。
	dup, err := x.engine.Process(t.Context(), o.input)
	require.NoError(t, err)
	require.True(t, dup.Duplicate)
	require.Equal(t, ids, c.persisted(t, x, reading))
	e.check(t, x, ids)
	extra, err := x.db.Claim(t.Context(), c.Tenant, "COMMAND", 2)
	require.NoError(t, err)
	require.Empty(t, extra)
	t.Logf("接管并确认 seq=%d，原提交超时=%t，重投去重=%t，冻结转速=%d，状态修订=1，执行=%d，命令派发=%d，通知请求=1",
		proof.Sequence, proof.Timeout, o.result.Duplicate, reading, len(o.result.Executions), e.calls)
}
