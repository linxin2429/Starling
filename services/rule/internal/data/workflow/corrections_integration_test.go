//go:build integration

package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func finishDelay(t *testing.T, x *rig) wf.Action {
	t.Helper()
	ctx := t.Context()
	rows, err := x.db.ClaimTimers(ctx, x.tenant, wf.Register, 16)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	w := rows[0]
	fire := uid()
	proof := wf.TimerProof{
		TenantID: x.tenant, Kind: "delay", ID: w.ID, FireID: fire, MID: fire, Generation: w.Generation,
		FireAt:        w.FireAt,
		PayloadDigest: sha256.Sum256(w.Payload), Digest: sha256.Sum256([]byte(fire)),
	}
	x.clk.Advance(w.FireAt.Sub(x.db.now()))
	x.cat.now = x.db.now()
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	require.NoError(t, x.db.ApplyTimer(ctx, w, proof, wf.Registered, "", x.db.now().Add(time.Minute)))
	count, err := x.engine.TickTimers(ctx, x.tenant, wf.Settle, 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	return x.claim(t, "RECEIPT")
}

func sharedRawFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	x.device()
	b := x.cat.b
	d := &testDest{}
	x.engine.SetSubscription(d)
	n := re.Node{ID: "wait", Version: 1, Action: &re.Action{Kind: re.Delay, Delay: time.Second, Next: "send"}}
	sub := re.Node{ID: "send", Version: 1, Action: &re.Action{Kind: re.Subscription, Target: uid(), Revision: 1}}
	def := definition(n, sub)
	def.Trigger = re.Trigger{Kind: re.Raw, Topic: "upload/ts"}
	x.compile(t, def)
	raw := bytes.Repeat([]byte{255, 0, 17, 19}, 64<<10)
	at := x.db.now()
	mid := uid()
	in := wf.Input{
		ObjectType: "DEVICE", Consumer: "rule-events", Raw: raw, Digest: sha256.Sum256(raw),
		Envelope: re.Envelope{
			TenantID: x.tenant, MID: mid, RootMID: mid, Source: re.Raw,
			ProductID: b.ProductID, DeviceID: b.DeviceID, ObjectID: b.DeviceID, Topic: def.Trigger.Topic,
			EventTime: at, ReceiveTime: at,
		},
	}
	out, err := x.engine.Process(ctx, in)
	require.NoError(t, err)
	require.Len(t, out.Executions, 1)
	a := finishDelay(t, x)
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.Equal(t, "application/octet-stream", d.frozen.ContentType)
	require.Equal(t, def.Trigger.Topic, d.frozen.TopicClass)
	require.Equal(t, raw, d.frozen.Payload)
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		var maxAction, frame int
		if err := tx.Raw("SELECT max(octet_length(material)) FROM rule_action WHERE tenant_id=?",
			x.tenant).Scan(&maxAction).Error; err != nil {
			return err
		}
		require.Less(t, maxAction, 16<<10)
		if err := tx.Raw("SELECT octet_length(frame_cipher) FROM rule_input WHERE tenant_id=? AND input_mid=?",
			x.tenant, mid).Scan(&frame).Error; err != nil {
			return err
		}
		require.Greater(t, frame, len(raw))
		return nil
	}))
}

func manifestFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	def := definition(notify("first"))
	def.Guard.Cooldown = time.Minute
	x.compile(t, def)
	first, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	require.Equal(t, 1, first.ActionCount)
	x.clk.Advance(time.Second)
	second, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	require.Equal(t, wf.Skipped, second.Status)
	require.Zero(t, second.ActionCount)
	for _, exec := range []*wf.ExecutionView{&first, &second} {
		require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
			var row struct{ Candidates, DecisionDigest []byte }
			if err := tx.Raw("SELECT candidates,decision_digest FROM rule_input WHERE tenant_id=? AND input_mid=?",
				x.tenant, exec.InputMID).Scan(&row).Error; err != nil {
				return err
			}
			require.True(t, validDigest(row.Candidates, row.DecisionDigest))
			var manifest []selection
			require.NoError(t, json.Unmarshal(row.Candidates, &manifest))
			require.Len(t, manifest, 1)
			require.Equal(t, exec.ID, manifest[0].ExecutionID)
			var ids []string
			if err := tx.Raw("SELECT id FROM rule_action WHERE tenant_id=? AND execution_id=?", x.tenant,
				exec.ID).Scan(&ids).Error; err != nil {
				return err
			}
			require.ElementsMatch(t, ids, manifest[0].Actions)
			return nil
		}))
	}
}

func revokeFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	n := re.Node{ID: "wait", Version: 1, Action: &re.Action{Kind: re.Delay, Delay: time.Second, Next: "after"}}
	d := &testDest{}
	x.engine.SetSink(d)
	sink := re.Node{ID: "after", Version: 1, Action: &re.Action{Kind: re.Sink, Target: uid(), Revision: 1}}
	x.compile(t, definition(n, sink))
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	a := finishDelay(t, x)
	x.cat.reject = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "授权已撤销")
	require.NoError(t, x.engine.Deliver(ctx, a))
	cur := x.execution(t, v.ID)
	require.Equal(t, wf.Partial, cur.Status)
	require.Equal(t, "GRANT_REVOKED", cur.Reason)
	require.Empty(t, d.frozen.ActionID)
	require.Equal(t, 1, cur.ActionCount)
	act, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, act.View.Status)
}

func scriptFailureFlow(t *testing.T, x *rig) {
	t.Run("frozen_batch", func(t *testing.T) { scriptBatchFlow(t, newRig(t, x.db, x.clk)) })
	ctx := t.Context()
	node := re.Node{ID: "transform", Version: 1, Transform: &re.Transform{
		Script: "transform", Digest: strings.Repeat("a", 64), Timeout: time.Second,
		Outputs: map[string]re.Field{"temperature": {Type: re.Int}}, Next: "deliver",
	}}
	sink := re.Node{ID: "deliver", Version: 1, Action: &re.Action{Kind: re.Sink, Target: uid(), Revision: 1}}
	d := &testDest{}
	x.engine.SetSink(d)
	x.compile(t, definition(node, sink))
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	a := x.claim(t, "SCRIPT")
	cli := &scriptStub{output: scriptclient.Output{
		ID: a.View.ID, Status: scriptv1.ScriptOutput_STATUS_OK,
		Data: []byte(`{"temperature":"bad"}`),
	}}
	x.engine.Remote = &Remote{Clock: x.clk, Script: cli}
	require.NoError(t, x.engine.Deliver(ctx, a))
	cur := x.execution(t, v.ID)
	require.Equal(t, wf.Failed, cur.Status)
	require.Equal(t, "INVALID_SCRIPT_OUTPUT", cur.Reason)
	require.Empty(t, d.frozen.ActionID)
	act, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Failed, act.View.Status)
	require.Equal(t, "INVALID_SCRIPT_OUTPUT", act.View.Reason)
}

func platformFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	d := monitor()
	d.Trigger = re.Trigger{Kind: re.Security, SecurityKind: "AUTH_FAILURE"}
	d.Reads = nil
	d.Nodes[0].Window = &re.Window{
		Kind: re.SecurityWindow, OnEnter: "hot", OnExit: "cool",
		Lateness: new(time.Duration(0)),
	}
	x.compile(t, d)
	b := &x.cat.b
	b.PolicyID, b.PolicyRevision = uid(), 1
	b.Grant.Permissions = []string{"alarm:policy:manage", "rule:rule:publish"}
	subject := uid()
	restored := false
	x.cat.checkSelection = func(q wf.Selection) {
		require.Equal(t, "iam", q.SecuritySource)
		require.Equal(t, "IAM", q.SecurityScope)
		if q.Restore {
			restored = true
		}
	}
	start := x.db.now().Truncate(time.Minute)
	for i := range 2 {
		mid := uid()
		end := start.Add(time.Duration(i+1) * time.Minute)
		x.clk.Advance(end.Sub(x.db.now()) + 10*time.Millisecond)
		x.cat.now = x.db.now()
		_, err := x.engine.Process(ctx, wf.Input{
			Consumer: "rule-security", ObjectType: "PLATFORM", SecuritySource: "iam", SecurityScope: "IAM",
			Digest: sha256.Sum256([]byte(mid)), Envelope: re.Envelope{
				TenantID: x.tenant, MID: mid, RootMID: mid, ObjectID: subject, SecurityKind: "AUTH_FAILURE",
				Source:      re.Security,
				WindowStart: end.Add(-time.Minute), WindowEnd: end, Complete: true, Value: 50,
				ReceiveTime: x.db.now(), EventTime: end,
			},
		})
		require.NoError(t, err)
	}
	a := x.claim(t, "ACTION")
	require.NotEmpty(t, a.Wire)
	x.engine.Remote = &testRemote{result: wf.Result{
		Status: wf.Succeeded, Revision: 1, DownstreamID: uid(),
		CompletedAt: x.db.now(),
	}}
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.True(t, restored)
	require.Equal(t, wf.Succeeded, x.execution(t, a.View.ExecutionID).Status)
	assertHistoricalSignal(t, x, a)
}

func assertHistoricalSignal(t *testing.T, x *rig, a wf.Action) {
	t.Helper()
	ctx := t.Context()
	x.clk.Advance(8 * 24 * time.Hour)
	x.cat.now = x.db.now()
	x.engine.Internal = nil
	d := a.Dispatch
	ok, err := x.engine.CheckManagedAction(ctx, x.tenant, d.DestinationID, 1, d.DeviceID, a.View.ID)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = x.engine.CheckManagedAction(ctx, x.tenant, d.DestinationID, 2, d.DeviceID, a.View.ID)
	require.NoError(t, err)
	require.False(t, ok)
	actions, err := x.engine.ManagedActions(ctx, x.tenant, []string{a.View.ID, uid(), a.View.ID})
	require.NoError(t, err)
	require.Len(t, actions, 1)
	require.Equal(t, d.DestinationID, actions[a.View.ID].DestinationID)
	foreign, err := x.engine.ManagedActions(ctx, uid(), []string{a.View.ID})
	require.NoError(t, err)
	require.Empty(t, foreign)
	_, err = x.engine.ManagedActions(ctx, x.tenant, make([]string, 501))
	require.Error(t, err)
}

func callNode(name string, b wf.Binding) re.Node {
	return re.Node{ID: name, Version: 1, Action: &re.Action{
		Kind: re.CallScene, Target: b.RuleID, BindingID: b.BindingID, VersionID: b.VersionID,
		Revision: b.BindingRevision,
	}}
}

func (x *rig) child(t *testing.T, nodes ...re.Node) wf.Binding {
	t.Helper()
	old := x.cat.b
	x.cat.b.RuleID, x.cat.b.BindingID, x.cat.b.VersionID, x.cat.b.Grant.ID = uid(), uid(), uid(), uid()
	d := definition(nodes...)
	d.Trigger.Kind = re.Child
	x.compile(t, d)
	b := x.cat.b
	if x.cat.history == nil {
		x.cat.history = make(map[string]wf.Binding)
	}
	x.cat.history[b.VersionID] = b
	x.cat.b = old
	return b
}

func nestedFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	dest := &testDest{}
	x.engine.SetSink(dest)
	wait := re.Node{ID: "wait", Version: 1, Action: &re.Action{Kind: re.Delay, Delay: time.Second, Next: "sink"}}
	sink := re.Node{ID: "sink", Version: 1, Action: &re.Action{Kind: re.Sink, Target: uid(), Revision: 1}}
	leaf := x.child(t, wait, sink)
	third := x.child(t, callNode("third", leaf))
	second := x.child(t, callNode("second", third))
	def := definition(callNode("root", second))
	def.Trigger.Kind = re.Webhook
	x.compile(t, def)
	r := x.request()
	r.SourceEventID, r.AccessKeyRef, r.AppRevision = uid(), uid(), 2
	_, err := x.engine.Run(ctx, r)
	require.NoError(t, err)
	for i := range 3 {
		a := x.claim(t, "ACTION")
		require.Len(t, a.Dispatch.Ancestors, i)
		require.Equal(t, r.AccessKeyRef, a.Dispatch.AccessKeyRef)
		require.NoError(t, x.engine.Deliver(ctx, a))
	}
	a := finishDelay(t, x)
	require.Len(t, a.Dispatch.Ancestors, 3)
	require.Equal(t, r.AccessKeyRef, a.Dispatch.AccessKeyRef)
	require.Equal(t, r.Grant.ID, a.Dispatch.Initiator.ID)
	x.cat.authorize = func(d wf.Dispatch) error {
		if d.RuleID == r.RuleID {
			require.Equal(t, r.AccessKeyRef, d.AccessKeyRef)
			return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "原 APP 已撤销")
		}
		return nil
	}
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.Empty(t, dest.frozen.ActionID)
	v := x.execution(t, a.View.ExecutionID)
	require.Equal(t, "GRANT_REVOKED", v.Reason)
	require.Equal(t, wf.Partial, v.Status)
}

func parallelFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	child := x.child(t, re.Node{ID: "done", Version: 1, Stop: &re.Stop{}})
	l, r := callNode("left", child), callNode("right", child)
	l.Action.Next, r.Action.Next = "join", "join"
	fork := re.Node{ID: "both", Version: 1, Fork: &re.Fork{JoinID: "join", Paths: []re.Case{{
		ID:   "alpha",
		Next: "left",
	}, {ID: "beta", Next: "right"}}}}
	join := re.Node{ID: "join", Version: 1, Join: &re.Join{
		SourceID: "both", Mode: "ALL_SUCCESS",
		Timeout: time.Minute, Next: "stop",
	}}
	x.compile(t, definition(fork, l, r, join, re.Node{ID: "stop", Version: 1, Stop: &re.Stop{}}))
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	pair, err := x.db.Claim(ctx, x.tenant, "ACTION", 2)
	require.NoError(t, err)
	require.Len(t, pair, 2)
	seen := map[string]bool{}
	for i := range pair {
		a := pair[1-i]
		require.NoError(t, x.engine.Deliver(ctx, a))
		updated, loadErr := x.db.Action(ctx, x.tenant, a.View.ID)
		require.NoError(t, loadErr)
		require.Equal(t, wf.Succeeded, updated.View.Status)
		id := updated.View.DownstreamID
		sub := x.execution(t, id)
		require.False(t, seen[id])
		seen[id] = true
		require.Equal(t, wf.Succeeded, sub.Status)
		// 复用原路径更换 MID，不得绕过反馈环检查。
		require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
			for _, source := range []*wf.ExecutionView{&sub, &v} {
				prior := *source
				prior.ID, prior.InputMID, prior.Hop = uid(), uid(), 1
				repeated, e := x.db.repeated(tx, prior, wf.Input{Parent: &a.Dispatch}, x.db.now())
				require.NoError(t, e)
				require.True(t, repeated)
			}
			return nil
		}))
	}
	require.Equal(t, wf.Succeeded, x.execution(t, v.ID).Status)
}

func notifyReceiptFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	n := notify("send")
	n.Action.Completion = wf.Succeeded
	n.Action.Next = "after"
	x.compile(t, definition(n, notify("after")))
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	x.clk.Advance(30 * time.Minute)
	x.cat.now = x.db.now()
	a := x.claim(t, "RECEIPT")
	sent := x.db.now()
	remote := &testRemote{result: wf.Result{
		Revision: 1, DownstreamID: a.NotificationID, Status: wf.Accepted,
		AcceptedAt: sent, ReconcileUntil: sent.Add(72 * time.Hour),
	}}
	x.engine.Remote = remote
	require.Equal(t, v.CreatedAt.Add(time.Hour), a.Dispatch.Deadline)
	require.True(t, v.Deadline.Equal(a.View.Deadline))
	require.NoError(t, x.engine.Deliver(ctx, a))
	x.clk.Advance(30 * time.Minute)
	require.NoError(t, x.engine.Deliver(ctx, x.claim(t, "RECEIPT")))
	held, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Accepted, held.View.Status)
	require.True(t, held.View.GateSatisfiedAt.IsZero())
	x.clk.Advance(5 * time.Minute)
	x.cat.now = x.db.now()
	remote.result.Status, remote.result.Revision, remote.result.CompletedAt = wf.Succeeded, 2, x.db.now()
	require.NoError(t, x.engine.Deliver(ctx, x.claim(t, "RECEIPT")))
	final, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, final.View.Status)
	require.True(t, x.db.now().Equal(final.View.GateSatisfiedAt))
	require.Equal(t, 2, x.execution(t, v.ID).ActionCount)
}

func rejectedCommand(x *rig, a wf.Action, cmd string) wf.Input {
	b := x.cat.b
	mid := uid()
	return wf.Input{
		Consumer: "rule-eval", Digest: sha256.Sum256([]byte(mid)), ObjectType: "DEVICE",
		Command: &wf.CommandFact{
			ActionID: a.View.ID, ID: cmd, Creator: "system:rule", CreatedAt: a.View.CreatedAt,
			FinishedAt: x.db.now(), Attempts: 1, ErrorReason: "COMMAND_DELIVERY_REJECTED",
		},
		Envelope: re.Envelope{
			TenantID: x.tenant, DeviceID: b.DeviceID, ProductID: b.ProductID, ObjectID: b.DeviceID,
			Source: re.Command, State: wf.Failed, Method: "speed", DeliveryUnconfirmed: new(false), Revision: 2,
			TerminalRevision: 2,
			EventTime:        x.db.now(), ReceiveTime: x.db.now(), MID: mid, RootMID: a.Dispatch.RootMID,
			CausationMID: a.Dispatch.CausationMID, Hop: int(a.Dispatch.Hop),
		},
	}
}

type overlapCommand struct {
	*commandService
	receive func() error
}

func (c *overlapCommand) IssueRuleCommand(
	ctx context.Context, q *commandv1.IssueRuleCommandRequest, opts ...grpc.CallOption,
) (*commandv1.IssueRuleCommandResponse, error) {
	if c.receive != nil {
		if err := c.receive(); err != nil {
			return nil, err
		}
	}
	return c.commandService.IssueRuleCommand(ctx, q, opts...)
}

func commandOrderingFlow(t *testing.T, x *rig) {
	for _, order := range []string{"rpc", "event", "overlap", "revoked"} {
		t.Run(order, func(t *testing.T) {
			child := newRig(t, x.db, x.clk)
			checkRejection(t, child, order)
		})
	}
}

func checkRejection(t *testing.T, x *rig, order string) {
	ctx := t.Context()
	x.device()
	b := &x.cat.b
	b.Grant.Permissions = commandPermissions("command:property:set")
	old := x.db.Targets
	x.db.Targets = target(b.TenantID, b.ProductID, "set", "speed")
	t.Cleanup(func() { x.db.Targets = old })
	set := re.Node{ID: "set", Version: 1, Action: &re.Action{
		Kind: re.SetProperty, Method: "speed", Target: "current", Completion: wf.Succeeded, OnFailure: "failed",
		Inputs: []re.Assignment{{Key: "speed", Type: re.Int, Literal: &re.Value{Type: re.Int, Int: 42}}},
	}}
	x.compile(t, definition(set, notify("failed")))
	r := x.request()
	r.DeviceID, r.ProductID = b.DeviceID, b.ProductID
	v, err := x.engine.Run(ctx, r)
	require.NoError(t, err)
	a := x.claim(t, "COMMAND")
	event := rejectedCommand(x, a, uid())
	publish := func() error { _, processErr := x.engine.Process(ctx, event); return processErr }
	reply := &commandv1.IssueRuleCommandResponse{
		State: commandv1.Command_STATE_FAILED, Revision: 2, TerminalRevision: new(int64(2)), Attempts: 1,
		DeviceId: b.DeviceID, VersionId: b.VersionID, CommandMid: event.Command.ID,
		ErrorReason: event.Command.ErrorReason,
		CreateTime:  timestamppb.New(a.View.CreatedAt), FinishTime: timestamppb.New(x.db.now()),
	}
	rpc := &overlapCommand{commandService: &commandService{reply: reply}}
	x.engine.Remote = &Remote{Clock: x.clk, Command: rpc}
	switch order {
	case "event":
		require.NoError(t, x.db.Arm(ctx, a))
		require.NoError(t, publish())
	case "overlap":
		rpc.receive = publish
	case "revoked":
		x.cat.reject = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "发布授权已撤销")
	}
	require.NoError(t, x.engine.Deliver(ctx, a))
	if order == "rpc" {
		contradictory := rejectedCommand(x, a, event.Command.ID)
		contradictory.Command.ErrorReason = "COMMAND_DELIVERY_UNKNOWN"
		_, bad := x.engine.Process(ctx, contradictory)
		require.Error(t, bad)
		require.NoError(t, publish())
	}
	current, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	summary := x.execution(t, v.ID)
	if order == "revoked" {
		require.Nil(t, rpc.request)
		require.Equal(t, wf.Canceled, current.View.Status)
		require.Equal(t, "GRANT_REVOKED", summary.Reason)
		require.Equal(t, 1, summary.ActionCount)
		return
	}
	require.Equal(t, wf.Failed, current.View.Status)
	require.Equal(t, 2, summary.ActionCount)
	require.Equal(t, "COMMAND_DELIVERY_REJECTED", current.View.Reason)
}

type batchScripts struct {
	calls  int
	groups [][]string
}

func (s *batchScripts) TransformRule(
	_ context.Context, _ scriptclient.RuleScriptRef, _ uuid.UUID, items []scriptclient.Input,
) ([]scriptclient.Output, error) {
	s.calls++
	ids := make([]string, 0, len(items))
	replies := make([]scriptclient.Output, len(items))
	for i, item := range items {
		ids = append(ids, item.ID)
		replies[i] = scriptclient.Output{ID: item.ID, Status: scriptv1.ScriptOutput_STATUS_OK, Data: []byte(`{"temperature":42}`)}
		if i == 1 {
			replies[i].Data = []byte(`{"temperature":"bad"}`)
		}
	}
	s.groups = append(s.groups, ids)
	return replies, nil
}

func scriptBatchFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	node := re.Node{ID: "transform", Version: 1, Transform: &re.Transform{
		Script: "transform", Digest: strings.Repeat("a", 64), Timeout: time.Second,
		Outputs: map[string]re.Field{"temperature": {Type: re.Int}}, Next: "deliver",
	}}
	sink := re.Node{ID: "deliver", Version: 1, Action: &re.Action{
		Kind: re.Sink, Target: uid(), Revision: 1,
		Inputs: []re.Assignment{{Key: "reading", Type: re.Int, Expression: "out.transform.temperature"}},
	}}
	d := &testDest{}
	x.engine.SetSink(d)
	x.compile(t, definition(node, sink))
	for range 2 {
		_, err := x.engine.Run(ctx, x.request())
		require.NoError(t, err)
	}
	rows, err := x.db.Claim(ctx, x.tenant, "SCRIPT", 16)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	cli := &batchScripts{}
	x.engine.Remote = &Remote{Clock: x.clk, Script: cli}
	require.NoError(t, x.engine.DeliverScripts(ctx, rows))
	require.Equal(t, 1, cli.calls)
	require.Equal(t, [][]string{{rows[0].View.ID, rows[1].View.ID}}, cli.groups)
	require.JSONEq(t, `{"reading":42}`, string(d.frozen.Payload))
	accepted, err := x.db.Action(ctx, x.tenant, rows[0].View.ID)
	require.NoError(t, err)
	require.True(t, validDigest(accepted.TransformResult, accepted.TransformDigest))
	require.JSONEq(t, `{"temperature":42}`, string(accepted.TransformResult))
	failed, err := x.db.Action(ctx, x.tenant, rows[1].View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Failed, failed.View.Status)
	require.Empty(t, failed.TransformResult)
	require.Error(t, x.engine.DeliverScripts(ctx, rows))
	require.Equal(t, 1, cli.calls)
}
