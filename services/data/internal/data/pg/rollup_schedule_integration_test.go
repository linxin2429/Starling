//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func newPlan(t *testing.T, d *testutil.DB, tenant, pid uuid.UUID, start time.Time) (context.Context,
	*pg.Control, rollup.Plan, rollup.Schedule, *clock.Fake,
) {
	t.Helper()
	ctx, c, g := newControl(t, d, tenant)
	clk := clock.NewFake(start)
	c.Clock = clk
	p, err := c.ChangePolicy(ctx, policyInput(t, g, pid, true))
	require.NoError(t, err)
	due, err := c.DueSchedules(ctx, pg.Due{})
	require.NoError(t, err)
	require.Len(t, due, 1)
	paused, err := c.ClaimSchedule(ctx, tenant, false)
	require.NoError(t, err)
	require.Zero(t, paused.ID)
	s, err := c.ClaimSchedule(ctx, tenant, true)
	require.NoError(t, err)
	require.Equal(t, due[0].ID, s.ID)
	require.EqualValues(t, 1, s.Revision)
	require.Equal(t, rollup.Minute(tenant), s.Minute)
	require.True(t, s.Due(clk.Now()))
	require.NoError(t, c.SettleSchedule(ctx, s, rollup.Sync{}, nil))
	require.ErrorIs(t, c.SettleSchedule(ctx, s, rollup.Sync{}, nil), biz.ErrIngestPending)
	plan, err := c.EnablingPlan(ctx, s)
	require.NoError(t, err)
	require.Equal(t, p, plan.Policy)
	require.NoError(t, c.Counted(ctx, plan, 1, "page"))
	require.ErrorIs(t, c.Counted(ctx, plan, 1, ""), biz.ErrIngestPending)
	plan, err = c.EnablingPlan(ctx, s)
	require.NoError(t, err)
	require.Equal(t, "page", plan.CountToken)
	require.ErrorIs(t, c.Counted(ctx, plan, 10, ""), biz.ErrQuotaExceeded)
	require.NoError(t, c.Counted(ctx, plan, 1, ""))
	plan.Policy, err = c.GetPolicy(ctx, tenant, p.ID)
	require.NoError(t, err)
	require.Equal(t, rollup.Active, plan.State)
	require.EqualValues(t, 2, plan.SeriesCount)
	return ctx, c, plan, s, clk
}

func fireSchedule(ctx context.Context, t *testing.T, c *pg.Control, s rollup.Schedule, at time.Time) {
	t.Helper()
	occurrence := rollup.Occurrence{Seq: 1, Revision: s.Revision, FireID: idgen.New(), FireTime: at}
	require.NoError(t, c.Hint(ctx, s.TenantID, s.ID, occurrence))
	require.NoError(t, c.Hint(ctx, s.TenantID, s.ID, occurrence))
	conflict := occurrence
	conflict.FireID = idgen.New()
	require.ErrorIs(t, c.Hint(ctx, s.TenantID, s.ID, conflict), rollup.ErrConflict)
	claimed, err := c.ClaimSchedule(ctx, s.TenantID, true)
	require.NoError(t, err)
	require.EqualValues(t, 1, claimed.WakeSeq)
	require.NoError(t, c.SettleSchedule(ctx, claimed,
		rollup.Sync{Occurrences: []rollup.Occurrence{occurrence}}, nil))
	require.NoError(t, c.Hint(ctx, s.TenantID, s.ID, conflict))
	require.NoError(t, c.Arrange(ctx, s))
}

func testSchedule(t *testing.T, d *testutil.DB) {
	tenant, pid := idgen.New(), idgen.New()
	start := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	ctx, c, p, s, clk := newPlan(t, d, tenant, pid, start)
	clk.Advance(72*time.Hour + time.Duration(s.Minute)*time.Minute)
	fireSchedule(ctx, t, c, s, clk.Now())
	for range 6 {
		require.NoError(t, c.Arrange(ctx, s))
	}
	scoped := db.WithTenant(ctx, tenant.String())
	require.NoError(t, d.App.InTx(scoped, func(ctx context.Context) error {
		r := d.App.Conn(ctx)
		var count int
		require.NoError(t, r.Raw("SELECT count(id) FROM rollup_window WHERE tenant_id=?",
			tenant).Scan(&count).Error)
		require.Equal(t, 75, count)
		return r.Exec(`INSERT INTO coverage_gap (id,tenant_id,incident_id,sources,range_start,range_end,cause,
 state,repair_seq)
  VALUES (?,?,?,1,?,?,'write','repair',1)`, idgen.New(), tenant, idgen.New(), start, start.Add(2*time.Hour)).Error
	}))
	require.NoError(t, c.Arrange(ctx, s))
	require.NoError(t, d.App.InTx(scoped, func(ctx context.Context) error {
		var count int
		require.NoError(t,
			d.App.Conn(ctx).Raw("SELECT count(id) FROM rollup_window WHERE tenant_id=? AND repair_seq=1",
				tenant).Scan(&count).Error)
		require.Equal(t, 3, count)
		return nil
	}))
	clk.Advance(time.Hour)
	claimed, err := c.ClaimSchedule(ctx, tenant, true)
	require.NoError(t, err)
	require.NoError(t, c.SettleSchedule(ctx, claimed, rollup.Sync{}, biz.ErrUnavailable))
	clk.Advance(time.Minute)
	claimed, err = c.ClaimSchedule(ctx, tenant, true)
	require.NoError(t, err)
	require.NoError(t, c.SettleSchedule(ctx, claimed, rollup.Sync{Occurrences: []rollup.Occurrence{
		{Seq: 2, MissingEnd: 5}, {
			Seq: 6, Revision: 1, FireTime: clk.Now().Truncate(time.Hour).Add(time.Duration(s.Minute) * time.Minute),
			GapEnd: clk.Now().Add(time.Microsecond),
		},
	}}, nil))
	require.NoError(t, c.Suspend(ctx, p, errorx.ReasonQuotaExceeded))
	stopped, err := c.GetPolicy(ctx, tenant, p.ID)
	require.NoError(t, err)
	require.Equal(t, rollup.Suspended, stopped.State)
	require.Zero(t, stopped.SeriesCount)
	claimed, err = c.ClaimSchedule(ctx, tenant, false)
	require.NoError(t, err)
	require.Equal(t, s.ID, claimed.ID)
	require.False(t, claimed.DesiredEnabled)
	require.EqualValues(t, 6, claimed.SettledSeq)
	require.NoError(t, c.SettleSchedule(ctx, claimed, rollup.Sync{More: true}, nil))
	clk.Advance(5 * time.Second)
	claimed, err = c.ClaimSchedule(ctx, tenant, false)
	require.NoError(t, err)
	require.Equal(t, "disabling", claimed.State)
	require.True(t, claimed.Due(clk.Now()))
	require.NoError(t, c.SettleSchedule(ctx, claimed, rollup.Sync{Occurrences: []rollup.Occurrence{{
		Seq: 7, Revision: claimed.Revision, FireID: idgen.New(), FireTime: rollup.LastScheduled(clk.Now(), s.Minute),
	}}}, nil))
	clk.Advance(24 * time.Hour)
	claimed, err = c.ClaimSchedule(ctx, tenant, false)
	require.NoError(t, err)
	require.Equal(t, rollup.Disabled, claimed.State)
	require.EqualValues(t, 7, claimed.SettledSeq)
	require.False(t, claimed.Due(clk.Now()))
}
