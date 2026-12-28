//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (r *projectionRun) takeover(t *testing.T, f *projectionFact) {
	t.Helper()
	ctx := t.Context()
	require.Equal(t, *f, r.fact(t))
	// 只逐出当前测试键。接管副本重新建立连接池和信封服务，不能复用先前的进程内缓存。
	removed, err := r.admin.Del(ctx, r.key).Result()
	require.NoError(t, err)
	require.EqualValues(t, 1, removed)
	r.db = r.access.replica(t, r.clk)
	deps := r.engine.Dependencies
	deps.Store = r.db
	r.engine = wf.New(deps)
	r.restore(t, f)

	r.first.Redelivered = true
	res, err := r.engine.Process(ctx, r.first)
	require.NoError(t, err)
	require.True(t, res.Duplicate)
	require.Empty(t, res.Executions)
	require.NoError(t, r.engine.ObserveTimer(ctx, r.timer))
	n, err := r.engine.TickTimers(ctx, r.tenant, wf.Settle, 1)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, *f, r.fact(t))
	a := r.claim(t, "ACTION")
	r.checkSignal(t, f, &a)
	r.deliver(t, &a)
	r.reconcile(t, f)
	t.Logf("接管完成，租户 %s，状态 %s 修订 %d，水位 %s，持续 %s",
		r.tenant, f.StateID, f.Revision, f.Watermark.UTC().Format(time.RFC3339Nano),
		r.timer.FireAt.Sub(r.initial.Snapshot.Start))
	t.Logf("执行 %s、动作 %s、信号 %d 各一次，PG 断开时交付零次", f.ExecutionID, f.ActionID, f.SignalSeq)
}

func (r *projectionRun) restore(t *testing.T, f *projectionFact) {
	t.Helper()
	cp := r.checkpoint(t)
	require.True(t, cp.Found)
	require.Equal(t, r.initial.ID, cp.ID)
	s := &cp.Snapshot
	require.True(t, s.Active)
	require.Equal(t, f.Revision, s.Revision)
	require.True(t, s.Start.Equal(f.StartedAt))
	require.True(t, s.Watermark.Equal(f.Watermark))
	require.True(t, s.LastSignal.Equal(r.timer.FireAt))
	if f.Revision == 3 {
		require.True(t, s.Recovering)
		require.Equal(t, 10*time.Second, s.Deadline.Sub(s.Start))
	}
	plain, err := s.MarshalBinary()
	require.NoError(t, err)
	require.True(t, validDigest(plain, f.Digest))
	require.Equal(t, plain, r.projected(t, s.Revision))
	ttl, err := r.admin.PTTL(t.Context(), r.key).Result()
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, 24*time.Hour)
}

func (r *projectionRun) checkSignal(t *testing.T, f *projectionFact, a *wf.Action) {
	t.Helper()
	require.Equal(t, f.ExecutionID, a.View.ExecutionID)
	require.Equal(t, f.ActionID, a.View.ID)
	require.Equal(t, f.RequestID, a.Dispatch.RequestID)
	require.Equal(t, "RAISE", a.Intent.Signal)
	b := &r.cat.b
	signal, err := r.engine.GetAlarmSignal(t.Context(), wf.SignalKey{
		TenantID: r.tenant, PolicyID: b.PolicyID, ObjectType: "DEVICE", ObjectID: b.DeviceID,
		PolicyRevision: b.PolicyRevision, Sequence: f.SignalSeq,
	})
	require.NoError(t, err)
	require.Equal(t, f.ActionID, signal.ActionID)
	require.Equal(t, a.Wire, signal.Signal)
	var body alarmv1.AlarmSignal
	require.NoError(t, proto.Unmarshal(signal.Signal, &body))
	require.Equal(t, alarmv1.SignalKind_SIGNAL_KIND_RAISE, body.GetSignal())
	require.Equal(t, f.ActionID, body.GetActionId())
	require.EqualValues(t, 1, body.GetSignalSeq())
	e := body.GetEvidence()
	require.True(t, e.GetFirstTime().AsTime().Equal(r.initial.Snapshot.Start))
	require.True(t, e.GetDeadline().AsTime().Equal(r.timer.FireAt))
	require.True(t, e.GetWatermark().AsTime().Equal(r.timer.FireAt))
}

// 只记录本地交付尝试，不连接任何外部接收端。
type projectionReceiver struct {
	wf.Remote
	issued []string
	result wf.Result
}

func (v *projectionReceiver) Issue(_ context.Context, a wf.Action) (wf.Result, error) {
	v.issued = append(v.issued, a.View.ID)
	return v.result, nil
}

func (r *projectionRun) deliver(t *testing.T, a *wf.Action) {
	t.Helper()
	ctx := t.Context()
	rec := &projectionReceiver{result: wf.Result{
		Status: wf.Succeeded, Revision: 1, DownstreamID: uid(), CompletedAt: r.db.now(),
	}}
	// 已领取且缓存有效时，另一副本丢失 PG 仍必须拒绝交付。
	opts := r.db.Options
	opts.DB = r.access.pool(t, "rule", false)
	require.NoError(t, opts.DB.Ping(ctx))
	opts.DB.Close()
	unavailable := NewStore(opts)
	deps := r.engine.Dependencies
	deps.Store = unavailable
	deps.Remote = rec
	offline := wf.New(deps)
	s := &r.initial.Snapshot
	_, err := unavailable.LoadState(ctx, s.Key, s.ValidFrom, s.Semantic)
	require.Error(t, err)
	require.Error(t, offline.Deliver(ctx, *a))
	require.Empty(t, rec.issued)
	r.engine.Remote = rec
	require.NoError(t, r.engine.Deliver(ctx, *a))
	require.Equal(t, []string{a.View.ID}, rec.issued)
	require.Equal(t, wf.Succeeded, r.execution(t, a.View.ExecutionID).Status)
	rest, err := r.db.Claim(ctx, r.tenant, "ACTION", 1)
	require.NoError(t, err)
	require.Empty(t, rest)
}

func (r *projectionRun) reconcile(t *testing.T, f *projectionFact) {
	t.Helper()
	const q = `WITH owner AS (SELECT ?::uuid tenant)
 SELECT (SELECT count(*) FROM rule_state WHERE tenant_id=owner.tenant) AS states,
 (SELECT count(*) FROM rule_input WHERE tenant_id=owner.tenant) AS inputs,
 (SELECT count(*) FROM rule_input i JOIN mq_inbox m ON m.consumer=i.consumer AND m.mid=i.input_mid
   WHERE i.tenant_id=owner.tenant) AS marked,
 (SELECT count(*) FROM rule_execution WHERE tenant_id=owner.tenant) AS executions,
 (SELECT count(*) FROM rule_action WHERE tenant_id=owner.tenant) AS actions,
 (SELECT count(*) FROM rule_signal_cursor WHERE tenant_id=owner.tenant AND signal_seq=1) AS cursors,
 (SELECT count(*) FROM rule_alarm_signal WHERE tenant_id=owner.tenant) AS signals
 FROM owner`
	var rows struct{ States, Inputs, Marked, Executions, Actions, Cursors, Signals int64 }
	require.NoError(t, r.db.transaction(t.Context(), r.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(q, r.tenant).Scan(&rows))
	}))
	require.EqualValues(t, 1, rows.States)
	require.Equal(t, f.Revision, rows.Inputs)
	require.Equal(t, rows.Inputs, rows.Marked)
	require.EqualValues(t, 1, rows.Executions)
	require.EqualValues(t, 1, rows.Actions)
	require.EqualValues(t, 1, rows.Cursors)
	require.EqualValues(t, 1, rows.Signals)
	require.Equal(t, *f, r.fact(t))
	r.restore(t, f)
}
