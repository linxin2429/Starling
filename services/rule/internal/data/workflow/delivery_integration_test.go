//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"

	"github.com/linxin2429/Starling/pkg/errorx"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (x *rig) claim(t *testing.T, class string) wf.Action {
	t.Helper()
	actions, err := x.db.Claim(t.Context(), x.tenant, class, 4)
	require.NoError(t, err)
	require.Len(t, actions, 1)
	return actions[0]
}

func (x *rig) execution(t *testing.T, id string) wf.ExecutionView {
	t.Helper()
	v, err := x.engine.GetExecution(t.Context(), wf.Query{TenantID: x.tenant, ExecutionID: id, All: true})
	require.NoError(t, err)
	return v
}

func notify(id string) re.Node {
	return re.Node{ID: id, Version: 1, Action: &re.Action{Kind: re.Notify, Target: uid(), Revision: 1}}
}

func feedback(x *rig, a wf.Action, revision int64, status string) wf.Feedback {
	mid := uid()
	return wf.Feedback{
		TenantID: x.tenant, ActionID: a.View.ID, MID: mid, Consumer: "rule-notify", Kind: string(re.Notify),
		Digest: sha256.Sum256([]byte(mid)), RouteID: a.Dispatch.DestinationID, RouteRevision: a.Dispatch.TargetRevision,
		Result: wf.Result{Revision: revision, DownstreamID: a.NotificationID, Status: status, CompletedAt: x.db.now()},
	}
}

func notifyFlow(t *testing.T, x *rig) {
	n, m := notify("first"), notify("second")
	n.Action.Next = "second"
	x.compile(t, definition(n, m))
	ctx := t.Context()
	run := x.request()
	v, err := x.engine.Run(ctx, run)
	require.NoError(t, err)
	require.Equal(t, wf.Waiting, v.Status)
	q := wf.Query{TenantID: x.tenant, ExecutionID: v.ID, All: true, Limit: 20}
	actions, err := x.engine.ListActions(ctx, q)
	require.NoError(t, err)
	require.Len(t, actions, 1)
	q.ActionID = actions[0].ID
	action, err := x.engine.GetAction(ctx, q)
	require.NoError(t, err)
	a, err := x.db.Action(ctx, x.tenant, action.ID)
	require.NoError(t, err)
	require.Empty(t, a.PreparationFailure)
	require.NotEmpty(t, a.Wire)
	until, scope, err := x.engine.CheckNotificationAuthorization(ctx, x.tenant, a.NotificationID,
		a.View.ID, n.Action.Target, 1, a.RequestHash)
	require.NoError(t, err)
	require.True(t, until.After(x.db.now()))
	require.Equal(t, x.cat.b.RuleID, scope)
	_, _, err = x.engine.CheckNotificationAuthorization(ctx, x.tenant, a.NotificationID, a.View.ID, n.Action.Target, 2,
		a.RequestHash)
	require.Error(t, err)
	f := feedback(x, a, 2, wf.Succeeded)
	require.NoError(t, x.engine.Receive(ctx, f))
	require.NoError(t, x.engine.Receive(ctx, f))
	require.NoError(t, x.engine.Receive(ctx, feedback(x, a, 1, wf.Waiting)))
	bad := f
	bad.RouteID = uid()
	require.Error(t, x.engine.Receive(ctx, bad))
	claimed := x.claim(t, "RECEIPT")
	empty, err := x.db.Claim(ctx, x.tenant, "RECEIPT", 1)
	require.NoError(t, err)
	require.Empty(t, empty)
	require.NoError(t, x.engine.Deliver(ctx, claimed))
	require.Error(t, x.engine.Deliver(ctx, claimed))
	v = x.execution(t, v.ID)
	require.Equal(t, wf.Waiting, v.Status)
	require.Equal(t, 2, v.ActionCount)
	x.clk.Advance(time.Second)
	second := x.claim(t, "RECEIPT")
	require.Equal(t, m.ID, second.Intent.NodeID)
	require.NoError(t, x.engine.Receive(ctx, feedback(x, second, 1, wf.Succeeded)))
	require.NoError(t, x.engine.Deliver(ctx, second))
	v = x.execution(t, v.ID)
	require.Equal(t, wf.Succeeded, v.Status)
	require.NotEmpty(t, v.CompletedAt)
}

type testDest struct {
	result    wf.Result
	frozen    wf.Dispatch
	freezeErr error
	committed int64
	retryID   string
}

func (d *testDest) Prepare(context.Context, string) error         { return nil }
func (d *testDest) Freeze(_ context.Context, a wf.Dispatch) error { d.frozen = a; return d.freezeErr }

func (d *testDest) Result(context.Context, string, string) (wf.Result, error) { return d.result, nil }

func (d *testDest) CommitResult(_ context.Context, _, _ string, revision int64) error {
	d.committed = revision
	return nil
}
func (d *testDest) Retry(_ context.Context, _, _, id string) error { d.retryID = id; return nil }

func sinkFlow(t *testing.T, x *rig) {
	d := &testDest{}
	x.engine.SetSink(d)
	n := re.Node{ID: "send", Version: 1, Action: &re.Action{Kind: re.Sink, Target: uid(), Revision: 1}}
	x.compile(t, definition(n))
	ctx := t.Context()
	r := x.request()
	d.freezeErr = errorx.Unavailable(errorx.ReasonUnavailable, "共享背压")
	_, err := x.engine.Run(ctx, r)
	require.Error(t, err)
	d.freezeErr = errorx.FailedPrecondition("RULE_SINK_QUOTA", "目标额度耗尽")
	v, err := x.engine.Run(ctx, r)
	require.NoError(t, err)
	x.clk.Advance(time.Second)
	limited := x.claim(t, "RECEIPT")
	require.Equal(t, "TARGET_QUOTA", limited.PreparationFailure)
	require.NoError(t, x.engine.Deliver(ctx, limited))
	require.Equal(t, wf.Failed, x.execution(t, v.ID).Status)

	d.freezeErr = nil
	r = x.request()
	v, err = x.engine.Run(ctx, r)
	require.NoError(t, err)
	require.Equal(t, v.ID, d.frozen.ExecutionID)
	_, err = x.engine.AuthorizeAction(ctx, x.tenant, d.frozen.ActionID)
	require.NoError(t, err)
	x.clk.Advance(time.Second)
	a := x.claim(t, "RECEIPT")
	d.result = wf.Result{
		Status: wf.Failed, Revision: 1, Retryable: true, Reason: "REQUEST_DENIED",
		CompletedAt: x.db.now(),
	}
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.Equal(t, int64(1), d.committed)
	v = x.execution(t, v.ID)
	require.Equal(t, wf.Failed, v.Status)
	retry := wf.RetryRequest{
		TenantID: x.tenant, ExecutionID: v.ID, ActionID: a.View.ID,
		RequestID: r.RequestID, ActorID: r.ActorID, Reason: "已恢复", ExpectedRevision: 2,
	}
	_, err = x.db.Retry(ctx, retry, wf.RetryApproval{Until: x.db.now()})
	require.True(t, errorx.IsReason(err, "RULE_RETRY_UNSAFE"))
	retried, err := x.engine.RetryAction(ctx, retry)
	require.NoError(t, err)
	again, err := x.engine.RetryAction(ctx, retry)
	require.NoError(t, err)
	require.Equal(t, retried.ID, again.ID)
	checkRetryAudit(t, x, a, retry, retried)
	d.result = wf.Result{Status: wf.Succeeded, Revision: 2, CompletedAt: x.db.now()}
	a = x.claim(t, "RECEIPT")
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.Equal(t, retry.RequestID, d.retryID)
	require.Equal(t, int64(2), d.committed)
	require.Equal(t, wf.Succeeded, x.execution(t, v.ID).Status)
	_, err = x.engine.AuthorizeSinkQuery(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
}

func checkRetryAudit(t *testing.T, x *rig, a wf.Action, retry wf.RetryRequest, out wf.ActionView) {
	t.Helper()
	var rows []struct{ Payload []byte }
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT payload FROM mq_outbox WHERE tenant_id=? AND subject='audit.rule.rule_action.retried'`,
			x.tenant).Scan(&rows).Error
	}))
	require.Len(t, rows, 1)
	var record eventv1.AuditRecord
	require.NoError(t, proto.Unmarshal(rows[0].Payload, &record))
	require.Equal(t, retry.ActorID, record.GetActor().GetId())
	before, after := record.GetOldValue().AsMap(), record.GetNewValue().AsMap()
	require.Equal(t, wf.Failed, before["status"])
	require.Equal(t, strconv.FormatInt(retry.ExpectedRevision, 10), before["revision"])
	require.Equal(t, wf.Ready, after["status"])
	require.Equal(t, strconv.FormatInt(out.Revision, 10), after["revision"])
	require.Equal(t, a.Dispatch.DestinationID, after["destination_id"])
	require.Equal(t, a.Dispatch.Grant.ID, after["grant_id"])
	require.Equal(t, retry.RequestID, after["request_id"])
	digest := sha256.Sum256([]byte(retry.Reason))
	require.Equal(t, hex.EncodeToString(digest[:]), after["reason_sha256"])
	require.NotContains(t, string(rows[0].Payload), retry.Reason)
}

func delayFlow(t *testing.T, x *rig) {
	n := re.Node{ID: "wait", Version: 1, Action: &re.Action{Kind: re.Delay, Delay: time.Second, Next: "after"}}
	x.compile(t, definition(n, notify("after")))
	ctx := t.Context()
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	waits, err := x.engine.ListWaits(ctx, wf.Query{
		TenantID: x.tenant, RuleID: x.cat.b.RuleID,
		BindingID: x.cat.b.BindingID, Limit: 10, All: true,
	})
	require.NoError(t, err)
	require.Len(t, waits, 1)
	rows, err := x.db.ClaimTimers(ctx, x.tenant, wf.Register, 32)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	w := rows[0]
	require.Equal(t, waits[0].ID, w.ID)
	fire := uid()
	proof := wf.TimerProof{
		TenantID: x.tenant, Kind: "delay", ID: w.ID, FireID: fire, MID: fire, Generation: 1, FireAt: w.FireAt,
		PayloadDigest: sha256.Sum256(w.Payload), Digest: sha256.Sum256([]byte(fire)),
	}
	require.Error(t, x.engine.ObserveTimer(ctx, proof))
	x.clk.Advance(time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	require.NoError(t, x.db.ApplyTimer(ctx, w, proof, wf.Registered, "", x.db.now().Add(time.Minute)))
	count, err := x.engine.TickTimers(ctx, x.tenant, wf.Settle, 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	count, err = x.engine.TickTimers(ctx, x.tenant, wf.Settle, 1)
	require.NoError(t, err)
	require.Zero(t, count)
	a := x.claim(t, "RECEIPT")
	require.NoError(t, x.engine.Deliver(ctx, a))
	v = x.execution(t, v.ID)
	require.Equal(t, 2, v.ActionCount)
	x.clk.Advance(time.Second)
	b := x.claim(t, "RECEIPT")
	require.Equal(t, "after", b.Intent.NodeID)
}

func rollbackFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	n := notify("send")
	n.Action.Next = "later"
	x.compile(t, definition(n, notify("later")))
	req := x.request()
	x.engine.Internal = nil
	_, err := x.engine.Run(ctx, req)
	require.Error(t, err)
	x.engine.Internal = func(id string) bool { return id == x.tenant }
	v, err := x.engine.Run(ctx, req)
	require.NoError(t, err)
	x.clk.Advance(time.Second)
	a := x.claim(t, "RECEIPT")
	x.engine.Internal = func(string) bool { return false }
	_, _, err = x.engine.CheckNotificationAuthorization(ctx, x.tenant, a.NotificationID, a.View.ID, n.Action.Target, 1,
		a.RequestHash)
	require.Error(t, err)
	require.NoError(t, x.engine.Receive(ctx, feedback(x, a, 2, wf.Succeeded)))
	require.NoError(t, x.engine.Deliver(ctx, a))
	old, err := x.engine.Run(ctx, req)
	require.NoError(t, err)
	require.Equal(t, v.ID, old.ID)
	require.Equal(t, 1, old.ActionCount)
	require.Equal(t, wf.Partial, old.Status)
	require.Equal(t, "ROLLOUT_DISABLED", old.Reason)
	require.NoError(t, x.engine.Schedule(ctx, x.cat.b, x.db.now(), false))
	require.Error(t, x.engine.Schedule(ctx, x.cat.b, x.db.now(), true))
	x.engine.Internal = func(string) bool { return true }
	x.engine.External = nil
	sink := &testDest{}
	x.engine.SetSink(sink)
	x.compile(t, definition(re.Node{ID: "sink", Version: 1, Action: &re.Action{
		Kind: re.Sink, Target: uid(),
		Revision: 1,
	}}))
	run, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	require.Empty(t, sink.frozen.ActionID)
	x.clk.Advance(time.Second)
	a = x.claim(t, "RECEIPT")
	require.Equal(t, "ROLLOUT_DISABLED", a.PreparationFailure)
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.Equal(t, wf.Canceled, x.execution(t, run.ID).Status)
}

type racingNotify struct {
	wf.Remote
	engine   *wf.Engine
	incoming wf.Feedback
}

func (r racingNotify) Lookup(ctx context.Context, _ wf.Action) (wf.Result, error) {
	if err := r.engine.Receive(ctx, r.incoming); err != nil {
		return wf.Result{}, err
	}
	stale := r.incoming.Result
	stale.Status, stale.Revision = wf.Failed, 1
	return stale, nil
}

func receiptRace(t *testing.T, x *rig) {
	ctx := t.Context()
	n, m := notify("first"), notify("second")
	n.Action.Next = "second"
	x.compile(t, definition(n, m))
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	x.clk.Advance(time.Second)
	a := x.claim(t, "RECEIPT")
	x.engine.Remote = racingNotify{engine: x.engine, incoming: feedback(x, a, 2, wf.Succeeded)}
	err = x.engine.Deliver(ctx, a)
	require.True(t, errorx.IsReason(err, errorx.ReasonConflict), "%v", err)
	q := wf.Query{TenantID: x.tenant, ExecutionID: v.ID, All: true, Limit: 20}
	before, err := x.engine.ListActions(ctx, q)
	require.NoError(t, err)
	require.Len(t, before, 1)
	require.Equal(t, wf.Waiting, before[0].Status)
	require.NoError(t, x.engine.Deliver(ctx, x.claim(t, "RECEIPT")))
	after, err := x.engine.ListActions(ctx, q)
	require.NoError(t, err)
	require.Len(t, after, 2)
}
