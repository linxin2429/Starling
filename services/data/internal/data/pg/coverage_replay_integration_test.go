//go:build integration

package pg_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testReplayRetirement(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	lease, err := j.Acquire(ctx)
	require.NoError(t, err)
	e := pg.Evidence{DB: d.App, Clock: j.Clock}
	p := &retirementProbe{t: t, j: j, guards: b.Guards}
	cut := func(u, retry int64, fail bool) {
		t.Helper()
		const query = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,state,lease_version,
			observed_at) VALUES(?,?,clock_timestamp(),?,ARRAY[?,8192]::bigint[],'uplink',1,clock_timestamp())`
		id := idgen.New()
		require.NoError(t, d.Writer.Conn(ctx).Exec(query, id, j.Epoch, make([]byte, 32), u).Error)
		const progress = `UPDATE ingest_progress SET contiguous_seq=CASE stream
  WHEN 'UPLINK_0' THEN ?::bigint WHEN 'UPLINK_1' THEN 8192 WHEN 'SCRIPT_RETRY' THEN ?::bigint ELSE 0 END`
		require.NoError(t, d.Writer.Conn(ctx).Exec(progress, u, retry).Error)
		const finish = `UPDATE ingest_checkpoint SET state='events',retry_seq=?,max_retry_seq=0,
    max_event_seq='{0,0}',events='{0,1}' WHERE id=?`
		require.NoError(t, d.Writer.Conn(ctx).Exec(finish, retry, id).Error)
		p.failGuard = fail
		r := pg.Retirer{Journal: j, Store: p, Audit: func(context.Context, pg.Retirement) {}}
		err := r.RunOnce(ctx, lease)
		if fail {
			require.ErrorIs(t, err, context.DeadlineExceeded)
		} else {
			require.NoError(t, err)
		}
	}
	u := coverage.ReplayOrigin{Epoch: j.Epoch, Partition: 0, Sequence: 4097, Isolated: 4097, Stream: b.Uplink[0].Name}
	r := coverage.ReplayOrigin{Epoch: j.Epoch, Partition: 1, Sequence: 1, Isolated: 7, Stream: b.ScriptRetry.Name}
	testBadReplays(t, e, d, u)
	slot := coverage.ReplaySlot{Origin: u, Target: 8193}
	_, err = e.ReserveReplay(ctx, slot)
	require.NoError(t, err)
	id, err := e.ReserveReplay(ctx, slot)
	require.NoError(t, err)
	require.NoError(t, e.WithdrawReplay(ctx, id))
	_, err = e.ReserveReplay(ctx, coverage.ReplaySlot{Origin: r, Target: 513})
	require.NoError(t, err)
	cut(8192, 0, false)
	require.EqualValues(t, 4096, p.guards[0].RetiredThrough)
	require.Zero(t, p.guards[1].RetiredThrough)
	cut(12288, 0, false)
	require.EqualValues(t, 12288, p.guards[0].RetiredThrough)
	require.Zero(t, p.guards[1].RetiredThrough)
	_, err = e.ReserveReplay(ctx, slot)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	cut(12288, 513, false)
	require.EqualValues(t, 8192, p.guards[1].RetiredThrough)
	_, err = e.ReplayBoundary(ctx, r)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	// 发布前已提交关闭意图，即使控制流回执未知，也拒绝再重放将关闭的位置。
	u.Sequence, u.Isolated = 12289, 12289
	_, err = e.ReplayBoundary(ctx, u)
	require.NoError(t, err)
	cut(16384, 513, true)
	_, err = e.ReserveReplay(ctx, coverage.ReplaySlot{Origin: u, Target: 16385})
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
}

func testBadReplays(t *testing.T, e pg.Evidence, d *testutil.DB, o coverage.ReplayOrigin) {
	t.Helper()
	ctx := t.Context()
	for _, bad := range []func(*coverage.ReplayOrigin){
		func(v *coverage.ReplayOrigin) { v.Epoch = idgen.New() },
		func(v *coverage.ReplayOrigin) { v.Partition = 2 },
		func(v *coverage.ReplayOrigin) { v.Stream = "UPLINK_1" },
		func(v *coverage.ReplayOrigin) { v.Sequence++ },
	} {
		v := o
		bad(&v)
		_, err := e.ReplayBoundary(ctx, v)
		require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	}
	_, err := e.ReserveReplay(ctx, coverage.ReplaySlot{Origin: o, Target: o.Isolated})
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	require.Error(t, d.App.Conn(ctx).Exec("UPDATE ingest_plan_gc SET retired_through=0").Error)
	require.Error(t, d.App.Conn(ctx).Exec("UPDATE ingest_progress SET contiguous_seq=0").Error)
	id, err := e.ReserveReplay(ctx, coverage.ReplaySlot{Origin: o, Target: o.Isolated + 1})
	require.NoError(t, err)
	require.Error(t, d.App.Conn(ctx).Exec("SELECT id FROM data_dlq_replay_fence").Error)
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, idgen.NewString()), func(ctx context.Context) error {
		res := d.App.Conn(ctx).Exec("DELETE FROM data_dlq_replay_fence WHERE id=?", id)
		require.Zero(t, res.RowsAffected)
		return res.Error
	}))
	require.NoError(t, e.WithdrawReplay(ctx, id))
}
