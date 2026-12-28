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
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func firstReview(t *testing.T, x *rig) wf.Action {
	t.Helper()
	ctx := t.Context()
	x.device()
	def := monitor()
	def.Guard.Cooldown = 30 * time.Second
	x.compile(t, def)
	b := x.cat.b
	sched := &testScheduler{}
	x.engine.Scheduler = sched
	x.engine.Remote = &testRemote{result: wf.Result{Status: wf.Succeeded, Revision: 1, DownstreamID: uid()}}
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		why, err := x.db.admit(tx, b, b.DeviceID, false, x.db.now())
		require.Empty(t, why)
		return err
	}))
	_, err := x.engine.Process(ctx, x.point(12))
	require.NoError(t, err)
	x.tick(t, wf.Register)
	x.clk.Advance(10 * time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, sched.proof))
	x.tick(t, wf.Settle)
	x.clk.Advance(time.Second)
	a := x.claim(t, "ACTION")
	require.Equal(t, wf.Waiting, a.View.Status)
	require.Empty(t, a.Wire)
	require.Equal(t, int64(1), a.ReviewRevision)
	return a
}

func transfer(t *testing.T, x *rig, compatible bool) {
	t.Helper()
	ctx := t.Context()
	b := &x.cat.b
	if x.cat.history == nil {
		x.cat.history = map[string]wf.Binding{}
	}
	x.cat.history[b.VersionID] = *b
	b.PolicyRevision++
	b.BindingRevision++
	b.VersionID = uid()
	b.Grant.ID = uid()
	b.Members[0].BindingRevision = b.BindingRevision
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(ctx context.Context, tx *gorm.DB) error {
		at := x.db.now()
		err := one(tx.Exec(`INSERT INTO rule_signal_fence(id,tenant_id,policy_id,revision,object_type,object_id,
 tuple_digest,dedup_values,compatible,state_epoch,final_signal_seq,membership_segment_id,grant_id,
 created_at,updated_at,created_by,updated_by)
 SELECT ?,tenant_id,policy_id,?,object_type,object_id,tuple_digest,dedup_values,?,state_epoch,signal_seq,
 membership_segment_id,grant_id,?,?,'system:rule','system:rule' FROM rule_signal_cursor
 WHERE tenant_id=? AND policy_id=? AND policy_revision=? AND signal_seq=0`,
			uid(), b.PolicyRevision, compatible, at, at, x.tenant, b.PolicyID, b.PolicyRevision-1))
		if err != nil {
			return err
		}
		return TransferReviews(ctx, tx, x.tenant, b.PolicyID, b.PolicyRevision-1, b.PolicyRevision, b.Grant.ID, at)
	}))
}

func reviewTransfer(t *testing.T, x *rig) {
	ctx := t.Context()
	a := firstReview(t, x)
	transfer(t, x, true)
	transfer(t, x, true)
	// 封口前认领的旧 worker 不得再分配信号序号。
	require.Error(t, x.engine.Deliver(ctx, a))
	current := x.claim(t, "ACTION")
	require.Equal(t, a.View.ID, current.View.ID)
	require.Equal(t, int64(3), current.ReviewRevision)
	// 新修订沿用之前已经计费的冷却，不得因切换获得突发额度。
	require.Error(t, x.engine.Deliver(ctx, current))
	x.clk.Advance(21 * time.Second)
	current = x.claim(t, "ACTION")
	require.NoError(t, x.engine.Deliver(ctx, current))
	got, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, got.View.Status)
	require.Equal(t, x.cat.b.Grant.ID, got.Dispatch.Grant.ID)
	var m alarmv1.AlarmSignal
	require.NoError(t, proto.Unmarshal(got.Wire, &m))
	require.Equal(t, int64(1), m.GetSignalSeq())
	require.Equal(t, int64(3), m.GetPolicyRevision())
	require.Equal(t, a.View.ID, m.GetActionId())
	require.Equal(t, x.cat.b.VersionID, m.GetVersionId())
}

func reviewCancel(t *testing.T, x *rig) {
	t.Run("late_exit", func(t *testing.T) { lateExit(t, newRig(t, x.db, x.clk)) })
	ctx := t.Context()
	a := firstReview(t, x)
	transfer(t, x, false)
	current := x.claim(t, "ACTION")
	require.Equal(t, "EVIDENCE_EXPIRED", current.PreparationFailure)
	require.NoError(t, x.engine.Deliver(ctx, current))
	got, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Skipped, got.View.Status)
	require.Empty(t, got.Wire)
}

func lateExit(t *testing.T, x *rig) {
	ctx := t.Context()
	x.device()
	x.compile(t, monitor())
	_, err := x.engine.Process(ctx, x.point(12))
	require.NoError(t, err)
	b := x.cat.b
	stale := b
	stale.StateEpoch = uid()
	now := x.db.now()
	require.NoError(t, x.engine.Schedule(ctx, stale, now, false))
	canceled, err := x.db.ClaimTimers(ctx, x.tenant, wf.Cancel, 16)
	require.NoError(t, err)
	require.Empty(t, canceled)
	pending, err := x.db.ClaimTimers(ctx, x.tenant, wf.Register, 16)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	w := pending[0]
	ts := &testScheduler{}
	proofs, err := ts.Timers(ctx, pending, false)
	require.NoError(t, err)
	require.NoError(t, x.engine.Schedule(ctx, b, now, false))
	require.NoError(t, x.db.ApplyTimer(ctx, w, proofs[0], wf.Registered, "", now))
	x.clk.Advance(w.FireAt.Sub(now))
	require.NoError(t, x.engine.ObserveTimer(ctx, proofs[0]))
	canceled, err = x.db.ClaimTimers(ctx, x.tenant, wf.Cancel, 16)
	require.NoError(t, err)
	require.Len(t, canceled, 1)
	require.Equal(t, w.ID, canceled[0].ID)
	require.Equal(t, wf.Canceled, canceled[0].Status)
	ready, err := x.db.ClaimTimers(ctx, x.tenant, wf.Settle, 16)
	require.NoError(t, err)
	require.Empty(t, ready)
	b.StateEpoch = uid()
	b.Definition.Nodes[0].Window = &re.Window{Kind: re.Missing, FirstGrace: time.Minute}
	require.NoError(t, x.engine.Schedule(ctx, b, x.db.now(), true))
	require.NoError(t, x.engine.Schedule(ctx, b, x.db.now(), false))
	activations, err := x.db.ClaimTimers(ctx, x.tenant, wf.Activate, 16)
	require.NoError(t, err)
	require.Empty(t, activations)
}
