//go:build integration

package data

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestReleaseCrash(t *testing.T) {
	pools := testkit.Open(t)
	bus, url := releaseBus(t, pools.App)
	for _, name := range []string{releasePrepared, releaseActivating, releaseSwitched} {
		for n := 1; n <= 3; n++ {
			t.Run(fmt.Sprintf("%s/%d", name, n), func(t *testing.T) {
				r := openSurvivor(t, pools)
				r.scenario(t, bus, releaseChild{
					IDs: r.releaseIDs, DSN: pools.Database.AppDSN,
					Password: pools.Database.Password, NATS: url, Point: name,
				})
			})
		}
	}
}

func (r *releaseReplica) scenario(t *testing.T, bus *mq.Conn, child releaseChild) {
	t.Helper()
	ctx := t.Context()
	_, err := r.cat.Manage(ctx, r.policy(1))
	require.NoError(t, err)
	first := r.recoverTask(t, bus, 1)
	review := r.alarms(t, first)
	draft := r.policy(2)
	pending, err := r.cat.Manage(ctx, draft)
	require.NoError(t, err)
	require.NoError(t, r.cat.Refresh(ctx, r.Tenant))
	before, err := r.selectAt(ctx, r.A, r.clock.Now())
	require.NoError(t, err)
	require.Equal(t, first.Version.ID, before.VersionID)
	child.Release, child.Task, child.At = pending.ID, pending.TaskID, r.clock.Now()
	proc := testutil.StartCrash(t, "TestReleaseCrashChild", child.Point, child)
	var proof releaseProof
	proc.Wait(t, &proof)
	require.Empty(t, proof.Failure)
	delivery := r.observe(t, bus, child.Point, proof, first, pending)
	proc.Kill(t)
	next := r.recoverTask(t, bus, 2)
	con, err := bus.JetStream().Consumer(ctx, mq.StreamTasks, releaseDurable)
	require.NoError(t, err)
	info, err := con.Info(ctx)
	require.NoError(t, err)
	require.Greater(t, info.Delivered.Consumer, delivery)
	r.checkTakeover(t, child.Point, proof, pending, next)
	r.checkBoundary(t, first, next, before, review)
	replay, err := r.cat.Manage(ctx, draft)
	require.NoError(t, err)
	require.Equal(t, next.ID, replay.ID)
	require.Equal(t, next.TaskID, replay.TaskID)
	require.Equal(t, next.Generation, replay.Generation)
	require.Equal(t, int64(2), replay.ActiveRevision)
	require.True(t, replay.Sealed)
	r.checkFences(t)
	r.verifyTotals(t)
	t.Logf("租户 %s 副本 %s 中断，由 %s 接管，任务 %s 代 %d，T=%s",
		r.Tenant, proof.Replica, r.name, next.TaskID, next.Generation, next.EffectiveAt.Format(time.RFC3339Nano))
}

func (r *releaseReplica) task(t *testing.T, id string) *lro.Task {
	t.Helper()
	var row *lro.Task
	require.NoError(t, r.reader.InTx(t.Context(), r.Tenant, func(ctx context.Context) error {
		var err error
		row, err = r.reader.Jobs.Get(ctx, r.reader.DB.Conn(ctx), uuid.MustParse(r.Tenant), uuid.MustParse(id))
		return err
	}))
	return row
}

// 从独立连接观测子进程已确认、尚未被终止时的数据。两端都完成同一份候选计划的编译。
func (r *releaseReplica) observe(
	t *testing.T, bus *mq.Conn, point string, p releaseProof, first, pending catalog.Release,
) uint64 {
	t.Helper()
	require.Equal(t, pending.ID, p.Release)
	require.Equal(t, pending.TaskID, p.Task)
	require.NotEmpty(t, p.Replica)
	require.NotEqual(t, r.name, p.Replica)
	require.Equal(t, int64(1), p.Step)
	require.Equal(t, 1, p.Total)
	require.Equal(t, p.Total, p.Cursor)
	ctx := t.Context()
	active, err := r.reader.Head(ctx, r.Tenant, r.Policy, 2)
	require.NoError(t, err)
	require.Equal(t, int64(1), active.ActiveRevision)
	task := r.task(t, p.Task)
	if point == releaseSwitched {
		require.Equal(t, lro.StateSucceeded, task.State)
		require.Equal(t, "COMMITTED", active.State)
		require.Equal(t, []string{first.Version.ID, pending.Version.ID, pending.Version.ID}, p.Selected)
	} else {
		require.Equal(t, lro.StateRunning, task.State)
		require.Equal(t, "PREPARING", active.State)
		require.Zero(t, active.EffectiveAt)
	}
	if point == releasePrepared {
		require.Equal(t, "PREPARING", p.State)
		require.Zero(t, p.EffectiveAt)
	} else {
		require.Equal(t, "COMMITTED", p.State)
		require.Equal(t, int64(2), p.Ready)
		require.True(t, p.EffectiveAt.After(r.clock.Now()))
	}
	r.checkStaged(t, pending.ID, p.Replica, point == releaseSwitched)
	con, err := bus.JetStream().Consumer(ctx, mq.StreamTasks, releaseDurable)
	require.NoError(t, err)
	info, err := con.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, info.NumAckPending)
	require.Greater(t, info.Delivered.Stream, info.AckFloor.Stream)
	return info.Delivered.Consumer
}

func (r *releaseReplica) checkStaged(t *testing.T, release, peer string, swapped bool) {
	t.Helper()
	require.NoError(t, r.reader.InTx(t.Context(), r.Tenant, func(ctx context.Context) error {
		tx := r.reader.DB.Conn(ctx)
		var stage struct{ ObjectID string }
		require.NoError(t, found(tx.Raw(`SELECT object_id FROM rule_stage
            WHERE tenant_id=? AND release_id=? AND completed_at IS NULL`, r.Tenant, release).Scan(&stage)))
		require.Equal(t, r.B, stage.ObjectID)
		var rows []struct {
			ReplicaID  string
			Generation int64
			Digest     []byte
		}
		require.NoError(t, tx.Raw(`SELECT replica_id,generation,digest FROM rule_replica
            WHERE tenant_id=? AND lease_until>? ORDER BY generation`, r.Tenant, r.clock.Now()).Scan(&rows).Error)
		require.Len(t, rows, 2)
		require.ElementsMatch(t, []string{peer, r.name}, []string{rows[0].ReplicaID, rows[1].ReplicaID})
		require.Equal(t, rows[0].Digest, rows[1].Digest)
		if swapped {
			require.Equal(t, peer, rows[1].ReplicaID)
			require.Equal(t, rows[0].Generation+1, rows[1].Generation)
		} else {
			require.Equal(t, rows[0].Generation, rows[1].Generation)
		}
		return nil
	}))
}

func (r *releaseReplica) checkTakeover(t *testing.T, point string, p releaseProof, pending, next catalog.Release) {
	t.Helper()
	require.Equal(t, pending.ID, next.ID)
	require.Equal(t, pending.Version.ID, next.Version.ID)
	require.Equal(t, int64(2), next.ReadyCount)
	require.Equal(t, pending.Base+2, next.Generation)
	task := r.task(t, p.Task)
	require.Equal(t, lro.StateSucceeded, task.State)
	require.Equal(t, int64(1), task.Step)
	if point == releaseSwitched {
		require.Equal(t, 1, task.Attempt)
	} else {
		require.GreaterOrEqual(t, task.Attempt, 2)
	}
	if point != releasePrepared {
		require.True(t, p.EffectiveAt.Equal(next.EffectiveAt))
		require.Equal(t, p.Generation, next.Generation)
	}
	old, err := r.reader.Head(t.Context(), r.Tenant, r.Policy, 1)
	require.NoError(t, err)
	require.Len(t, old.Items, 1)
	require.Len(t, next.Items, 1)
	require.Equal(t, old.Items[0].Binding.ID, next.Items[0].Binding.ID)
	require.True(t, next.EffectiveAt.Equal(old.Items[0].Until))
	require.True(t, next.EffectiveAt.Equal(next.Items[0].From))
}

func (r *releaseReplica) checkBoundary(t *testing.T, first, next catalog.Release, before wf.Binding, review wf.Action) {
	t.Helper()
	ctx := t.Context()
	at := next.EffectiveAt
	prior := at.Add(-time.Millisecond)
	r.advance(t, prior)
	r.reader.interrupted.Store(true)
	selected, err := r.selectAt(ctx, r.A, prior)
	require.NoError(t, err)
	require.Equal(t, first.Version.ID, selected.VersionID)
	edge := r.point(r.A, at)
	_, err = r.runtime.Process(ctx, edge)
	require.ErrorIs(t, err, errReleaseInterrupted)
	_, found, err := r.storage.Committed(ctx, edge)
	require.NoError(t, err)
	require.False(t, found)
	r.reader.interrupted.Store(false)
	require.ErrorIs(t, r.reader.InTx(ctx, r.Tenant, func(ctx context.Context) error {
		return r.cat.Lock(ctx, r.Tenant, []wf.Binding{before})
	}), catalog.ErrConflict)
	require.NoError(t, r.cat.Refresh(ctx, r.Tenant))
	old := r.point(r.A, prior)
	_, err = r.runtime.Process(ctx, old)
	require.NoError(t, err)
	frozen := r.decision(t, old, first.Version.ID)
	key := wf.SignalKey{TenantID: r.Tenant, PolicyID: r.Policy, PolicyRevision: 1, ObjectType: "DEVICE", ObjectID: r.A, Sequence: 2}
	signal, err := r.storage.Signal(ctx, key)
	require.NoError(t, err)
	require.NotEmpty(t, signal.ActionID)
	r.advance(t, at)
	require.NoError(t, r.cat.Refresh(ctx, r.Tenant))
	r.checkFences(t)
	r.tick(t, wf.Activate, 1)
	r.moveReview(t, review, at)
	edge.Redelivered = true
	inputs := []wf.Input{edge, r.point(r.A, at.Add(time.Millisecond))}
	for i := range inputs {
		r.advance(t, inputs[i].Envelope.ReceiveTime)
		_, err = r.runtime.Process(ctx, inputs[i])
		require.NoError(t, err)
		r.decision(t, inputs[i], next.Version.ID)
	}
	old.Redelivered = true
	repeat, err := r.runtime.Process(ctx, old)
	require.NoError(t, err)
	require.True(t, repeat.Duplicate)
	require.Equal(t, frozen, r.decision(t, old, first.Version.ID))
	same, err := r.storage.Signal(ctx, key)
	require.NoError(t, err)
	require.Equal(t, signal, same)
}

func (r *releaseReplica) verifyTotals(t *testing.T) {
	t.Helper()
	require.NoError(t, r.reader.InTx(t.Context(), r.Tenant, func(ctx context.Context) error {
		tx := r.reader.DB.Conn(ctx)
		for _, check := range []struct {
			sql  string
			want int
		}{
			{"SELECT count(*) FROM rule_task WHERE tenant_id=? AND state='succeeded'", 2},
			{"SELECT count(*) FROM rule_release WHERE tenant_id=?", 2},
			{"SELECT count(*) FROM rule_release_item WHERE tenant_id=?", 2},
			{"SELECT count(*) FROM rule_stage WHERE tenant_id=?", 4},
			{"SELECT count(*) FROM rule_stage WHERE tenant_id=? AND completed_at IS NULL", 0},
			{"SELECT count(*) FROM rule_input WHERE tenant_id=? AND consumer='rule-eval'", 3},
			{"SELECT count(*) FROM rule_input WHERE tenant_id=? AND consumer='rule-wait'", 7},
			{"SELECT count(*) FROM rule_execution WHERE tenant_id=?", 4},
			{"SELECT count(*) FROM rule_action WHERE tenant_id=?", 4},
			{"SELECT count(*) FROM rule_action WHERE tenant_id=? AND review_cursor_id IS NOT NULL", 0},
			{"SELECT count(*) FROM rule_alarm_signal WHERE tenant_id=?", 4},
			{"SELECT count(DISTINCT action_id) FROM rule_alarm_signal WHERE tenant_id=?", 4},
			{"SELECT sum(signal_seq) FROM rule_signal_cursor WHERE tenant_id=? AND policy_revision=1", 3},
			{"SELECT sum(signal_seq) FROM rule_signal_cursor WHERE tenant_id=? AND policy_revision=2", 1},
		} {
			var n int
			require.NoError(t, tx.Raw(check.sql, r.Tenant).Scan(&n).Error)
			require.Equal(t, check.want, n, check.sql)
		}
		return nil
	}))
}
