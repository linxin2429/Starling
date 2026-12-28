//go:build integration

package pg_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func TestRollupRecoveryPostgres(t *testing.T) {
	server, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	t.Run("counter", func(t *testing.T) { retryCounting(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("dependency", func(t *testing.T) { retryWindow(t, testutil.NewDB(t, server, clock.Real()), biz.ErrUnavailable) })
	t.Run("corrupt", func(t *testing.T) { retryWindow(t, testutil.NewDB(t, server, clock.Real()), rollup.ErrIntegrity) })
	t.Run("coverage", func(t *testing.T) {
		retryWindow(t, testutil.NewDB(t, server, clock.Real()), biz.ErrCoverageIncomplete)
	})
}

// 首个策略计数失败后，另一个产品可先行激活。重启计数只允许命中原策略、原页和原修订。
func retryCounting(t *testing.T, d *testutil.DB) {
	tenant := idgen.New()
	ctx, c, g := newControl(t, d, tenant)
	clk := clock.NewFake(time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC))
	c.Clock, c.MaxPolicies = clk, 2
	first, err := c.ChangePolicy(ctx, policyInput(t, g, idgen.New(), true))
	require.NoError(t, err)
	s, err := c.ClaimSchedule(ctx, tenant, true)
	require.NoError(t, err)
	require.NoError(t, c.SettleSchedule(ctx, s, rollup.Sync{}, nil))
	current := func() rollup.Plan {
		t.Helper()
		p, err := c.EnablingPlan(ctx, s)
		require.NoError(t, err)
		return p
	}
	p := current()
	require.Equal(t, first.ID, p.ID)
	require.NoError(t, c.Counted(ctx, p, 3, "expired"))
	next := current()
	clk.Advance(time.Second)
	second, err := c.ChangePolicy(ctx, policyInput(t, g, idgen.New(), true))
	require.NoError(t, err)
	clk.Advance(time.Second)
	require.NoError(t, c.RetryCount(ctx, next, false))
	other := current()
	require.Equal(t, second.ID, other.ID)
	require.NoError(t, c.Counted(ctx, other, 1, ""))
	require.Equal(t, next.CountToken, current().CountToken)
	require.EqualValues(t, 3, current().DeviceCount)
	stale := next
	stale.Revision++
	require.ErrorIs(t, c.RetryCount(ctx, stale, true), biz.ErrIngestPending)
	require.NoError(t, c.RetryCount(ctx, next, true))
	require.ErrorIs(t, c.RetryCount(ctx, next, true), biz.ErrIngestPending)
	require.ErrorIs(t, c.Counted(ctx, next, 1, ""), biz.ErrIngestPending)
	fresh := current()
	require.Empty(t, fresh.CountToken)
	require.Zero(t, fresh.DeviceCount)
	require.NoError(t, c.Counted(ctx, fresh, 2, ""))
	done, err := c.GetPolicy(ctx, tenant, p.ID)
	require.NoError(t, err)
	require.EqualValues(t, 2, done.SeriesCount)
	require.Equal(t, rollup.Active, done.State)
}

// 长时间不可用使窗口离开最近三个小时。故障解除后无需新发生或伪造事故即可重试同一目标。
func retryWindow(t *testing.T, d *testutil.DB, failure error) {
	ctx, z := newWindow(t, d)
	c, tenant := z.c, z.schedule.TenantID
	var previous rollup.Window
	claim := func() rollup.Window {
		t.Helper()
		w, err := c.ClaimWindow(ctx, tenant)
		require.NoError(t, err)
		return w
	}
	failures := 12
	if errors.Is(failure, biz.ErrCoverageIncomplete) {
		failures = 1
	}
	for n := range failures {
		previous = claim()
		require.NotZero(t, previous.ID)
		require.NoError(t, c.Reject(ctx, previous, failure))
		if n+1 < failures {
			z.clk.Advance(time.Minute)
		}
	}
	gap, err := c.GetPolicy(ctx, tenant, z.plan.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, gap.GapCount)
	require.NoError(t, c.Arrange(ctx, z.schedule))
	require.Zero(t, claim().ID)
	z.clk.Advance(5 * time.Hour)
	require.NoError(t, c.Arrange(ctx, z.schedule))
	if errors.Is(failure, biz.ErrCoverageIncomplete) {
		require.Zero(t, claim().ID)
		return
	}
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", z.clk.Now()).Error)
	w, proofs := z.claim(ctx, t)
	require.Equal(t, previous.ID, w.ID)
	require.Equal(t, previous.Target, w.Target)
	require.Equal(t, previous.RepairSeq, w.RepairSeq)
	require.NotEqual(t, previous.GenerationID, w.GenerationID)
	require.ErrorIs(t, c.Reject(ctx, previous, failure), biz.ErrIngestPending)
	require.NoError(t, c.CommitBatch(ctx, w, z.batch(w, nil), "", proofs))
	sealed, proofs := z.claim(ctx, t)
	roster, ready, err := c.Manifest(ctx, sealed)
	require.NoError(t, err)
	require.True(t, ready)
	require.NoError(t, c.Publish(ctx, sealed, roster, proofs))
	require.NoError(t, c.Arrange(ctx, z.schedule))
	require.Zero(t, claim().ID)
	done, err := c.GetPolicy(ctx, tenant, z.plan.ID)
	require.NoError(t, err)
	require.Zero(t, done.GapCount)
	require.Empty(t, done.ErrorReason)
	if errors.Is(failure, rollup.ErrIntegrity) {
		repairAfterRevision(ctx, t, d, z, w)
	}
}

// 产品换修订后，原授权不能再用于补算旧发布。事故展开必须保留修复前的滞后标记。
func repairAfterRevision(ctx context.Context, t *testing.T, d *testutil.DB, z windowSetup, w rollup.Window) {
	t.Helper()
	g := z.plan.Grant
	change := rollup.Change{ID: z.plan.ID, ExpectedRevision: z.plan.Revision, SetEnabled: true, Enabled: true}
	req, err := grant.NewRequest(g, "update_policy", uuid.New(), change)
	require.NoError(t, err)
	p, err := z.c.ChangePolicy(ctx, rollup.Input{Change: change, Request: req, Grant: g, Key: z.plan.ProductKey})
	require.NoError(t, err)
	require.Equal(t, rollup.Enabling, p.State)
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, g.TenantID.String()), func(ctx context.Context) error {
		const q = `INSERT INTO coverage_gap (id,tenant_id,incident_id,sources,range_start,range_end,cause,
 state,repair_seq) VALUES (?,?,?,1,?,?,'write','repair',1)`
		return d.App.Conn(ctx).Exec(q, idgen.New(), g.TenantID, idgen.New(), w.Start, w.Start.Add(time.Hour)).Error
	}))
	in := rollup.Request{
		Actor: g.Actor(), ProductID: z.plan.ProductID, Devices: []uuid.UUID{idgen.New()}, Paths: w.Plan.Paths,
		Granularity: "hour", Range: query.Range{Start: w.Start, End: w.Start.Add(time.Hour)},
	}
	for range 2 {
		require.NoError(t, z.c.Arrange(ctx, z.schedule))
		snap, err := z.c.Capture(ctx, in)
		require.NoError(t, err)
		require.Len(t, snap.Frames, 1)
		f := snap.Frames[0]
		require.True(t, f.Stale)
		require.Equal(t, "published", f.State)
		require.Equal(t, w.GenerationID, f.GenerationID)
	}
}
