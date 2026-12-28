//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func TestInspectionPostgres(t *testing.T) {
	server, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	t.Run("repair", func(t *testing.T) { testInspectionRepair(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("repair-race", func(t *testing.T) { testInspectionRepairRace(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("repair-status", func(t *testing.T) { testInspectionLateStatus(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("repair-epoch", func(t *testing.T) { testInspectionPreviousEpoch(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("daily", func(t *testing.T) { testInspectionDaily(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("expiry", func(t *testing.T) { testInspectionExpiry(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("publications", func(t *testing.T) { testInspectionPublications(t, testutil.NewDB(t, server, clock.Real())) })
	t.Run("baseline", func(t *testing.T) { testInspectionBaseline(t, testutil.NewDB(t, server, clock.Real())) })
}

func testInspectionDaily(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, _ := newJournal(t, d)
	api, _, req := newCoverage(t, d, j)
	_, c, _ := newControl(t, d, req.TenantID)
	c.Evidence = api
	now := api.Clock.Now().UTC()
	due := inspection.Due(now)
	require.Error(t, c.RegisterInspection(ctx, now.Add(time.Hour)))
	require.NoError(t, c.RegisterInspection(ctx, due))
	require.NoError(t, c.RegisterInspection(ctx, due.Add(-48*time.Hour)))
	lease, err := c.ClaimInspection(ctx)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, lease.ID)
	waiting, err := c.ClaimInspection(ctx)
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, waiting.ID)
	first, err := c.InspectionPage(ctx, lease)
	require.NoError(t, err)
	require.Equal(t, audit.PlatformTenantID, first.Cursor.Tenant.String())
	require.NoError(t, c.SaveInspection(ctx, lease, first))
	require.Error(t, c.SaveInspection(ctx, lease, first))
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, req.TenantID.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec(`INSERT INTO data_tenant_usage
 (id,tenant_id,active_export_count,created_by,updated_by) VALUES(?,?,1,'system:data','system:data')`,
			idgen.New(), req.TenantID).Error
	}))
	svc := inspection.Service{Ledger: c}
	var findings int64
	for range 50 {
		f, worked, err := svc.Step(ctx)
		require.NoError(t, err)
		if !worked {
			break
		}
		findings += f.Total()
	}
	require.Equal(t, int64(1), findings)
	last, err := c.LastInspection(ctx)
	require.NoError(t, err)
	require.True(t, last.IsZero())
	// API 仍冻结在同一业务日。平台巡检对主库校时，每页与真实 writer 一样续租，不能沿用冻结时钟。
	j.Clock = clock.Real()
	var worked bool
	for range 16 {
		version, acquireErr := j.Acquire(ctx)
		require.NoError(t, acquireErr)
		require.Positive(t, version)
		_, err = j.Inspect(ctx, version)
		require.NoError(t, err)
		_, worked, err = svc.Step(ctx)
		require.NoError(t, err)
		if worked {
			break
		}
	}
	require.True(t, worked)
	last, err = c.LastInspection(ctx)
	require.NoError(t, err)
	require.True(t, last.Equal(now))
	_, worked, err = svc.Step(ctx)
	require.NoError(t, err)
	require.False(t, worked)
	totals, err := c.ScanOverview(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), totals.Tenants)
	require.True(t, totals.CompletedAt.Equal(now))
}

func testInspectionBaseline(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	_, ctl, _ := newControl(t, d, q.TenantID)
	ctl.Evidence = api
	b, err := ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	require.Equal(t, j.Epoch, b.SourceEpoch)
	require.NotEqual(t, uuid.Nil, b.BatchID)
	q.CreatedAt = b.CutAt.Add(-time.Hour)
	seed := inspection.Seed{
		Target: query.Target{ProductID: q.ProductID, DeviceID: q.DeviceID},
		Prefix: coverage.Prefix{Verified: true, CutAt: b.CutAt, Epoch: 2, Rank: 3, EffectiveAt: b.CutAt.Add(-time.Minute)},
	}
	require.NoError(t, ctl.StageBaseline(ctx, b, []inspection.Seed{seed}, false))
	require.Error(t, ctl.StageBaseline(ctx, b, []inspection.Seed{seed}, false))
	other, err := ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, other.BatchID)
	v, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.False(t, v.Prefix.Verified)
	require.NoError(t, d.Writer.InTx(db.WithTenant(ctx, q.TenantID.String()), func(work context.Context) error {
		const gate = `SELECT pg_advisory_xact_lock_shared(hashtextextended('data.status_prefix/'||?::text,0))`
		if err := d.Writer.Conn(work).Exec(gate, q.TenantID.String()).Error; err != nil {
			return err
		}
		assert.Error(t, ctl.StageBaseline(ctx, b, nil, true))
		return nil
	}))
	require.NoError(t, writer.Observe(ctx, j.Epoch, []coverage.Observation{{
		TenantID: q.TenantID, ProductID: q.ProductID, DeviceID: q.DeviceID, At: b.CutAt, Epoch: 3, State: "online",
	}}))
	require.Error(t, ctl.StageBaseline(ctx, b, nil, true))
	j.Clock.(*clock.Fake).Advance(2 * time.Minute)
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", j.Clock.Now()).Error)
	next, err := ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	require.NotEqual(t, b.BatchID, next.BatchID)
	require.Error(t, ctl.StageBaseline(ctx, b, nil, true))
	created := inspection.Seed{
		Target: query.Target{ProductID: q.ProductID, DeviceID: idgen.New()},
		Prefix: coverage.Prefix{Verified: true, CutAt: b.CutAt.Add(time.Second)}, Creation: true,
	}
	require.NoError(t, ctl.StageBaseline(ctx, next, []inspection.Seed{seed, created}, true))
	v, err = api.Coverage(ctx, q)
	require.NoError(t, err)
	require.True(t, v.Prefix.Valid())
	require.Equal(t, int64(2), v.Prefix.Epoch)
	require.True(t, v.Prefix.EffectiveAt.Equal(seed.Prefix.EffectiveAt))
	require.Error(t, ctl.StageBaseline(ctx, next, nil, true))
	b, err = ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	require.Equal(t, next.BatchID, b.BatchID)
	require.False(t, b.FinishedAt.IsZero())
	require.Error(t, ctl.StageBaseline(ctx, b, []inspection.Seed{seed}, true))
	require.NoError(t, ctl.StageBaseline(ctx, b, []inspection.Seed{created}, true))
	testInspectionFold(t, d, ctl, writer, q, b)
}

func testLateStatus(t *testing.T, writer pg.Evidence, b inspection.Baseline, q coverage.Request) {
	t.Helper()
	var updates []string
	writer.StatusUpdated = func(_ context.Context, cause string) { updates = append(updates, cause) }
	obs := coverage.Observation{
		TenantID: q.TenantID, ProductID: q.ProductID, DeviceID: q.DeviceID, At: b.CutAt.Add(-2 * time.Minute),
		Epoch: 2, State: "offline",
	}
	for range 2 {
		require.NoError(t, writer.Observe(t.Context(), b.SourceEpoch, []coverage.Observation{obs}))
	}
	require.Equal(t, []string{"late"}, updates)
}

func testInspectionFold(t *testing.T, d *testutil.DB, ctl *pg.Control, writer pg.Evidence,
	q coverage.Request, b inspection.Baseline,
) {
	ctx := t.Context()
	rows, err := ctl.FoldPage(ctx, b)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.NoError(t, ctl.FinishFold(ctx, b, uuid.Nil, true))
	require.Error(t, ctl.FinishFold(ctx, b, uuid.Nil, true))
	ctl.Clock.(*clock.Fake).Advance(29*24*time.Hour - 4*time.Hour)
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", ctl.Clock.Now()).Error)
	b, err = ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	require.True(t, b.Target.After(b.CutAt))
	rows, err = ctl.FoldPage(ctx, b)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, q.DeviceID, rows[0].DeviceID)
	require.True(t, rows[0].State.Seed)
	testLateStatus(t, writer, b, q)
	q.Start, q.End = b.CutAt, b.Target
	snap, err := ctl.Coverage(ctx, q)
	require.NoError(t, err)
	candidate := snap.Prefix
	candidate.CutAt = b.Target
	item := inspection.FoldCommit{
		Batch: b, Request: q, Proof: snap,
		State: inspection.FoldState{
			After: query.Cursor{TS: b.CutAt.Add(time.Minute), MID: idgen.New()}, Next: candidate, SourceEpoch: b.SourceEpoch,
			Revision: snap.Revision, RouteRevision: snap.RouteRevision, StatusRevision: snap.Prefix.Revision,
		},
	}
	require.NoError(t, ctl.CommitFold(ctx, item))
	require.NoError(t, ctl.FinishFold(ctx, b, uuid.Nil, false))
	require.Error(t, ctl.CommitFold(ctx, item))
	b, err = ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	item.Batch = b
	rows, err = ctl.FoldPage(ctx, b)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	// 读回的时间可能使用另一种时区表示，只比较时刻。
	require.WithinDuration(t, item.State.After.TS, rows[0].State.After.TS, 0)
	require.Equal(t, item.State.After.MID, rows[0].State.After.MID)
	require.NoError(t, writer.Observe(ctx, b.SourceEpoch, []coverage.Observation{{
		TenantID: q.TenantID, DeviceID: q.DeviceID, ProductID: q.ProductID, At: b.CutAt, Epoch: 5, State: "offline",
	}}))
	item.Complete = true
	require.Error(t, ctl.CommitFold(ctx, item))
	item.Proof, err = ctl.Coverage(ctx, q)
	require.NoError(t, err)
	item.State.Next.Epoch, item.State.Next.EffectiveAt = 5, b.CutAt
	item.State.StatusRevision = item.Proof.Prefix.Revision
	require.NoError(t, ctl.CommitFold(ctx, item))
	require.NoError(t, ctl.FinishFold(ctx, b, q.DeviceID, false))
	b, err = ctl.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	require.Equal(t, q.DeviceID, b.FoldAfter)
	rows, err = ctl.FoldPage(ctx, b)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NoError(t, ctl.FinishFold(ctx, b, uuid.Nil, true))
}

func testInspectionExpiry(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	tenant, read, object := idgen.New(), idgen.New(), idgen.New()
	_, ctl, _ := newControl(t, d, tenant)
	now := ctl.Clock.Now().UTC().Truncate(time.Millisecond)
	tick := clock.NewFake(now)
	ctl.Clock = tick
	tenantCtx := db.WithTenant(ctx, tenant.String())
	require.NoError(t, d.App.InTx(tenantCtx, func(ctx context.Context) error {
		tx := d.App.Conn(ctx)
		const create = `INSERT INTO rule_aggregate_read
 (id,tenant_id,read_id,binding_id,version_id,occurrence_id,window_start,window_end,correction,
 accepted_at,deadline,source_epoch,uplink) VALUES(?,?,?,?,?,?,?,?,false,?,?,?,ARRAY[1,2])`
		start := now.Add(-2 * time.Hour)
		if err := tx.Exec(create, idgen.New(), tenant, read, idgen.New(), idgen.New(), idgen.New(),
			start.Add(-time.Hour), start, start, start.Add(24*time.Hour), idgen.New()).Error; err != nil {
			return err
		}
		const batch = `INSERT INTO rule_aggregate_batch(id,tenant_id,read_id,params_digest,device_digest,proof_digest,
 plan,stage_id,stage_digest,part_number,lease_until,split_active,updated_at)
 VALUES(?,?,?,?,?,?,'{}',?,?,4,?,true,?)`
		hash := make([]byte, 32)
		return tx.Exec(batch, idgen.New(), tenant, read, hash, hash, hash, object, hash, now.Add(time.Second), start).Error
	}))
	calls := 0
	remove := func(_ context.Context, ref ruleagg.Ref) error {
		calls++
		require.Equal(t, ruleagg.Ref{TenantID: tenant, ReadID: read, AttemptID: object}, ref)
		if calls == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}
	require.NoError(t, ctl.CleanupAggregates(ctx, tenant, remove))
	require.Equal(t, 0, calls)
	tick.Advance(2 * time.Second)
	require.ErrorIs(t, ctl.CleanupAggregates(ctx, tenant, remove), context.DeadlineExceeded)
	require.NoError(t, ctl.PruneAnalytics(ctx, tenant))
	require.NoError(t, ctl.CleanupAggregates(ctx, tenant, remove))
	require.NoError(t, ctl.CleanupAggregates(ctx, tenant, remove))
	require.Equal(t, 2, calls)
	count := func() int64 {
		var n int64
		require.NoError(t, d.App.InTx(tenantCtx, func(ctx context.Context) error {
			const q = "SELECT count(*) FROM rule_aggregate_batch WHERE tenant_id=?"
			return d.App.Conn(ctx).Raw(q, tenant).Scan(&n).Error
		}))
		return n
	}
	require.Equal(t, int64(1), count())
	tick.Advance(24 * time.Hour)
	require.NoError(t, ctl.PruneAnalytics(ctx, tenant))
	require.Zero(t, count())
	require.NoError(t, ctl.PruneInspections(ctx))
	testInspectionNoWriter(t, ctl, tick)
}

func testInspectionNoWriter(t *testing.T, ctl *pg.Control, tick *clock.Fake) {
	ctx := t.Context()
	for range 2 {
		now := tick.Now().UTC()
		require.NoError(t, ctl.RegisterInspection(ctx, inspection.Due(now)))
		svc := inspection.Service{Ledger: ctl}
		for range 30 {
			_, worked, err := svc.Step(ctx)
			require.NoError(t, err)
			if !worked {
				break
			}
		}
		last, err := ctl.LastInspection(ctx)
		require.NoError(t, err)
		require.True(t, last.Equal(now))
		tick.Advance(36 * 24 * time.Hour)
		require.NoError(t, ctl.PruneInspections(ctx))
	}
}

func testInspectionPublications(t *testing.T, d *testutil.DB) {
	j, _ := newJournal(t, d)
	api, _, q := newCoverage(t, d, j)
	ctx, c, grant := newControl(t, d, q.TenantID)
	c.Evidence = api
	b, err := c.ClaimBaseline(ctx, q.TenantID)
	require.NoError(t, err)
	require.NoError(t, c.StageBaseline(ctx, b, nil, true))
	policy, err := c.ChangePolicy(ctx, policyInput(t, grant, q.ProductID, true))
	require.NoError(t, err)
	due := inspection.Due(c.Clock.Now())
	ids := []uuid.UUID{idgen.New(), idgen.New(), idgen.New()}
	insertInspectionWindows(t, d, q, policy.ID, due.Truncate(24*time.Hour), ids)
	require.NoError(t, c.RegisterInspection(ctx, due))
	var read []uuid.UUID
	svc := inspection.Service{
		Ledger: c, Count: func(ctx context.Context, w inspection.Published) (int64, error) {
			require.Equal(t, int64(2), w.Rows)
			require.Equal(t, q.TenantID, w.TenantID)
			read = append(read, w.ID)
			stale := w
			stale.GenerationID = idgen.New()
			current, err := c.PublicationCurrent(ctx, stale)
			require.NoError(t, err)
			require.False(t, current)
			if w.ID == ids[0] {
				return 1, nil
			}
			return 2, nil
		},
	}
	var mismatches int64
	for range 45 {
		f, work, err := svc.Step(ctx)
		require.NoError(t, err)
		if !work {
			break
		}
		mismatches += f["batch"]
	}
	require.Equal(t, int64(1), mismatches)
	require.Equal(t, []uuid.UUID{ids[0], ids[2], ids[1]}, read)
	check := func(want int64) {
		require.NoError(t, c.PruneAnalytics(ctx, q.TenantID))
		require.NoError(t, d.App.InTx(db.WithTenant(ctx, q.TenantID.String()), func(ctx context.Context) error {
			var n int64
			const count = `SELECT count(*) FROM rollup_roster_page WHERE tenant_id=?`
			if err := d.App.Conn(ctx).Raw(count, q.TenantID).Scan(&n).Error; err != nil {
				return err
			}
			assert.Equal(t, want, n)
			return nil
		}))
	}
	check(2)
	j.Clock.(*clock.Fake).Advance(25 * time.Hour)
	check(1)
}

func insertInspectionWindows(t *testing.T, d *testutil.DB, q coverage.Request, policy uuid.UUID,
	day time.Time, ids []uuid.UUID,
) {
	t.Helper()
	ctx := db.WithTenant(t.Context(), q.TenantID.String())
	require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
		tx := d.App.Conn(ctx)
		const window = `INSERT INTO rollup_window
 (id,tenant_id,policy_id,product_id,granularity,window_start,paths,policy_revision,target_fire_at,state,
 published_generation_id,published_revision,published_roster_digest,published_roster_size,published_roster_pages,
 published_paths,compute_time,next_attempt_at,created_at)
 VALUES(?,?,?,?,'hour',?,'["p"]',1,?,'published',?,7,?,1,1,'["p","q"]',?,?,?)`
		hash := make([]byte, 32)
		for i, id := range ids {
			at := day.Add(-time.Duration(1+24*i) * time.Hour)
			if err := tx.Exec(window, id, q.TenantID, policy, q.ProductID, at, at, idgen.New(), hash, at, at, at).Error; err != nil {
				return err
			}
		}
		const page = `INSERT INTO rollup_roster_page(id,tenant_id,policy_id,roster_digest,page_no,first_device_id,
 last_device_id,body_size,page_digest,members) VALUES(?,?,?,?,1,?,?,16,?,?)`
		for i := range 2 {
			hash[0] = byte(i)
			if err := tx.Exec(page, idgen.New(), q.TenantID, policy, hash, q.DeviceID, q.DeviceID, hash, q.DeviceID[:]).Error; err != nil {
				return err
			}
		}
		const mark = `UPDATE data_prefix_checkpoint SET history_after=? WHERE tenant_id=?`
		return tx.Exec(mark, ids[1], q.TenantID).Error
	}))
}
