//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type retirementProbe struct {
	t                    *testing.T
	j                    *pg.Journal
	guards               []proof.Guard
	purges               [][2]int64
	attempts             []int64
	orphan               uint64
	failGuard, failPurge bool
}

func (p *retirementProbe) AdvanceGuard(ctx context.Context, g proof.Guard, last int64) (proof.Guard, error) {
	p.t.Helper()
	var committed bool
	const query = `SELECT intent=? AND guard_seq=? AND target_seq>=intent AND retired_through=?
        FROM ingest_plan_gc WHERE source_partition=?`
	require.NoError(p.t, p.j.DB.Conn(ctx).Raw(query, last, g.GuardSeq, g.RetiredThrough, g.Partition).Scan(&committed).Error)
	require.True(p.t, committed)
	require.Equal(p.t, p.guards[g.Partition], g)
	p.attempts = append(p.attempts, last)
	if p.failGuard {
		return proof.Guard{}, context.DeadlineExceeded
	}
	g.GuardSeq += 2
	g.RetiredThrough = last
	p.guards[g.Partition] = g
	return g, nil
}

func (p *retirementProbe) MaintenanceCost(int) (int, int) { return 1, 1 }

func (p *retirementProbe) HasClosed(_ context.Context, g proof.Guard, first, last int64) (bool, error) {
	p.t.Helper()
	_, err := proof.PurgeFilter(g, first, last)
	require.NoError(p.t, err)
	return p.orphan > 0, nil
}

func (p *retirementProbe) Purge(ctx context.Context, g proof.Guard, first, last int64) (uint64, error) {
	p.t.Helper()
	_, err := proof.PurgeFilter(g, first, last)
	require.NoError(p.t, err)
	var committed bool
	const query = `SELECT retired_through>=? AND intent IS NULL AND guard_seq=?
        AND purge_until=? FROM ingest_plan_gc WHERE source_partition=?`
	require.NoError(p.t, p.j.DB.Conn(ctx).Raw(query, last, g.GuardSeq, last, g.Partition).Scan(&committed).Error)
	require.True(p.t, committed)
	p.purges = append(p.purges, [2]int64{first, last})
	if p.failPurge {
		return 0, context.DeadlineExceeded
	}
	p.orphan = 0
	return 1, nil
}

func (p *retirementProbe) cut(uplink int64) {
	p.t.Helper()
	const query = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,state,lease_version,
    observed_at) VALUES(?,?,clock_timestamp(),?,ARRAY[?,0]::bigint[],'uplink',1,
    clock_timestamp())`
	cid := idgen.New()
	writer := p.j.DB.Conn(p.t.Context())
	require.NoError(p.t, writer.Exec(query, cid, p.j.Epoch, make([]byte, 32), uplink).Error)
	require.NoError(p.t, writer.Exec("UPDATE ingest_progress SET contiguous_seq=? WHERE stream='UPLINK_0'", uplink).Error)
	require.NoError(p.t, writer.Exec(`UPDATE ingest_checkpoint SET state='events',retry_seq=0,max_retry_seq=0,
    max_event_seq='{0,0}',events='{1,0}'
         WHERE id=?`, cid).Error)
}

func testRetire(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	lease, err := j.Acquire(ctx)
	require.NoError(t, err)
	p := &retirementProbe{t: t, j: j, guards: b.Guards}
	var actions []string
	var recovery *proof.GuardRecovery
	// 核实结果须晚于待核实的意图。意图每次更新后重新采集，不能依赖用例的执行速度。
	capture := func() {
		recovery = &proof.GuardRecovery{CapturedAt: time.Now().Add(time.Second), Guards: p.guards}
	}
	run := func(version int64) error {
		// 每项模拟独立的维护轮次。跨副本共享速率另由 testRetireBudget 验证。
		require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET maintenance_times=NULL").Error)
		r := pg.Retirer{Journal: j, Store: p, Recovery: recovery, Audit: func(_ context.Context, a pg.Retirement) {
			actions = append(actions, a.Action)
		}}
		return r.RunOnce(ctx, version)
	}
	require.NoError(t, run(lease))
	p.cut(2)
	require.NoError(t, run(lease))
	require.Empty(t, p.attempts)
	require.NoError(t, d.Writer.Conn(ctx).Exec(`UPDATE ingest_plan_gc SET
        pending_since=now()-interval '10 minutes' WHERE source_partition=0`).Error)
	p.failGuard = true
	require.ErrorIs(t, run(lease), context.DeadlineExceeded)
	p.cut(4096)
	p.failGuard = false
	require.Error(t, run(lease))
	require.Empty(t, p.purges)
	require.Equal(t, []int64{2}, p.attempts)
	require.NoError(t, j.Release(ctx))
	j.Owner = idgen.New()
	replacement, err := j.Acquire(ctx)
	require.NoError(t, err)
	require.Greater(t, replacement, lease)
	require.Error(t, run(lease))
	capture()
	require.NoError(t, run(replacement))
	require.Equal(t, []int64{2, 2}, p.attempts)
	require.Empty(t, p.purges)
	p.failPurge = true
	require.ErrorIs(t, run(replacement), context.DeadlineExceeded)
	p.cut(8192)
	p.failPurge = false
	require.NoError(t, run(replacement))
	require.Equal(t, [][2]int64{{1, 4096}, {1, 4096}, {4097, 8192}}, p.purges)
	p.orphan = 1
	p.failPurge = true
	require.ErrorIs(t, run(replacement), context.DeadlineExceeded)
	p.cut(12288)
	p.failPurge = false
	require.NoError(t, run(replacement))
	require.Contains(t, actions, "orphan")
	n := len(p.purges)
	require.Equal(t, p.purges[n-2], p.purges[n-1])
	require.NotContains(t, p.attempts, int64(12288))
	p.failGuard = true
	require.ErrorIs(t, run(replacement), context.DeadlineExceeded)
	p.guards[0].RetiredThrough = 12287
	p.guards[0].GuardSeq++
	capture()
	require.ErrorIs(t, run(replacement), coverage.ErrIdentity)
	p.guards[0].RetiredThrough++
	require.NoError(t, run(replacement))
	require.Contains(t, actions, "reconciled")
	require.NoError(t, run(replacement))
	require.Contains(t, p.purges, [2]int64{8193, 12288})
}

// 十个未满块的待清理位置用完请求预算后，切换租约持有者不能重置这一秒的请求数。
func testRetireBudget(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	lease, err := j.Acquire(ctx)
	require.NoError(t, err)
	p := &retirementProbe{t: t, j: j, guards: b.Guards}
	p.cut(20)
	p.guards[0].RetiredThrough = 20
	seed := `UPDATE ingest_plan_gc SET retired_through=20,target_seq=20,
		uplink_seq=20,retry_seq=0,checkpoint_id=(SELECT id FROM ingest_checkpoint LIMIT 1)
		WHERE source_partition=0`
	require.NoError(t, d.Writer.Conn(ctx).Exec(seed).Error)
	run := func(lease int64) {
		t.Helper()
		r := pg.Retirer{Journal: j, Store: p, Audit: func(context.Context, pg.Retirement) {}}
		require.NoError(t, r.RunOnce(ctx, lease))
	}
	run(lease)
	require.Len(t, p.purges, 10)
	require.NoError(t, j.Release(ctx))
	j.Owner = idgen.New()
	next, err := j.Acquire(ctx)
	require.NoError(t, err)
	require.Greater(t, next, lease)
	run(next)
	require.Len(t, p.purges, 10)
	// 移动测试时刻，不等待真实的一秒。
	const expired = `UPDATE ingest_health SET maintenance_times=array_fill(now()-interval '2 seconds',ARRAY[10])`
	require.NoError(t, d.Writer.Conn(ctx).Exec(expired).Error)
	run(next)
	require.Len(t, p.purges, 20)
}
