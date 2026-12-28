//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func scanFixture(t *testing.T, d *testutil.DB) (*wiring, *clock.Fake) {
	t.Helper()
	w, clk := rollupWiring(t)
	clk.Set(time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC))
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk})
	rec, err := audit.NewRecorder("data", writer, audit.WithClock(clk))
	require.NoError(t, err)
	w.identity = "api-1"
	w.control = &pg.Control{
		Evidence: pg.Evidence{DB: d.App, Clock: clk}, Audit: rec, Platform: d.Platform, Instance: w.identity,
	}
	return w, clk
}

func platformRecords(ctx context.Context, t *testing.T, d *testutil.DB, subject string) []*eventv1.AuditRecord {
	t.Helper()
	var payloads [][]byte
	require.NoError(t, d.App.Conn(ctx).Raw(
		"SELECT payload FROM mq_outbox WHERE tenant_id=? AND subject=?", audit.PlatformTenantID, subject,
	).Scan(&payloads).Error)
	rows := make([]*eventv1.AuditRecord, 0, len(payloads))
	for _, payload := range payloads {
		row := new(eventv1.AuditRecord)
		require.NoError(t, proto.Unmarshal(payload, row))
		require.Equal(t, audit.PlatformTenantID, row.GetTenantId())
		require.Equal(t, "data", row.GetActor().GetId())
		rows = append(rows, row)
	}
	return rows
}

// 保持真实 PG 页领取和进度 CAS，只模拟已经领取的旧 worker 恢复运行。
type heldPage struct {
	inspection.Ledger
	l inspection.Lease
}

func (h heldPage) ClaimInspection(context.Context) (inspection.Lease, error) {
	return h.l, nil
}

func testInspectionAudit(t *testing.T, d *testutil.DB) {
	w, clk := scanFixture(t, d)
	ctx := t.Context()
	c := w.control
	due := inspection.Due(clk.Now())
	require.NoError(t, c.RegisterInspection(ctx, due))
	require.NoError(t, c.RegisterInspection(ctx, due))
	old, err := c.ClaimInspection(ctx)
	require.NoError(t, err)
	require.NotZero(t, old.ID)
	clk.Advance(91 * time.Second)
	current, err := c.ClaimInspection(ctx)
	require.NoError(t, err)
	require.Equal(t, old.ID, current.ID)
	require.Equal(t, old.Version+1, current.Version)
	stale := inspection.Service{Ledger: heldPage{Ledger: c, l: old}}
	_, worked, err := stale.Step(ctx)
	require.False(t, worked)
	require.ErrorIs(t, err, pg.ErrScanLeaseLost)
	svc := inspection.Service{Ledger: heldPage{Ledger: c, l: current}}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	_, worked, err = svc.Step(stopped)
	require.False(t, worked)
	require.ErrorIs(t, err, context.Canceled)
	_, worked, err = svc.Step(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	svc.Ledger = c
	m := newAnalyticsMetrics(w.app.Metrics())
	for range 3 {
		require.NoError(t, inspectPages(ctx, svc, m))
	}
	registered := platformRecords(t.Context(), t, d, "audit.data.data_orphan_check.registered")
	require.Len(t, registered, 1)
	require.Equal(t, "2026-12-27", registered[0].GetNewValue().AsMap()["plan_day"])
	resumed := platformRecords(t.Context(), t, d, "audit.data.data_orphan_check.resumed")
	require.Len(t, resumed, 1)
	require.Equal(t, "2", resumed[0].GetNewValue().AsMap()["revision"])
	completed := platformRecords(t.Context(), t, d, "audit.data.data_orphan_check.completed")
	require.Len(t, completed, 1)
	require.Equal(t, "0", completed[0].GetNewValue().AsMap()["item_count"])
	require.Equal(t, registered[0].GetResourceName(), completed[0].GetResourceName())
	require.Equal(t, old.StartedAt.UTC().Format(time.RFC3339Nano), completed[0].GetNewValue().AsMap()["started_at"])
	failed := platformRecords(t.Context(), t, d, "audit.data.data_orphan_check.failed")
	require.Len(t, failed, 2)
	reasons := make([]string, 0, len(failed))
	for _, row := range failed {
		require.Equal(t, eventv1.AuditRecord_RESULT_FAILED, row.GetResult())
		require.Equal(t, completed[0].GetResourceName(), row.GetResourceName())
		reasons = append(reasons, row.GetErrorReason())
	}
	require.ElementsMatch(t, []string{"DATA_INSPECTION_LEASE_LOST", errorx.ReasonCanceled}, reasons)

	total, err := c.ScanOverview(ctx)
	require.NoError(t, err)
	require.Zero(t, total.Tenants)
	total, err = c.ScanOverview(stopped)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, total)
	checks := platformRecords(t.Context(), t, d, "audit.data.data_coverage.scanned")
	require.Len(t, checks, 2)
	require.ElementsMatch(t, []string{"", errorx.ReasonCanceled}, []string{
		checks[0].GetErrorReason(), checks[1].GetErrorReason(),
	})
	for _, row := range checks {
		v := row.GetNewValue().AsMap()
		require.Equal(t, "api-1", v["instance"])
		require.NotEmpty(t, v["started_at"])
		require.NotEmpty(t, v["finished_at"])
	}
}

func testDispatchAudit(t *testing.T, d *testutil.DB) {
	w, clk := scanFixture(t, d)
	scan, err := w.newDataScan("rollup_dispatch", time.Minute)
	require.NoError(t, err)
	list := w.due()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	empty := func(ctx context.Context) ([]uuid.UUID, error) {
		calls++
		ids, err := list(ctx)
		if calls == 13 {
			cancel()
		} else {
			clk.Advance(5 * time.Second)
		}
		return ids, err
	}
	task := w.rotation("rollup-dispatch", 5*time.Second, 4, scan, empty, nil)
	require.NoError(t, task.Run(ctx))
	require.Equal(t, 13, calls)
	const subject = "audit.data.scan.rollup_dispatch"
	records := platformRecords(t.Context(), t, d, subject)
	require.Len(t, records, 4)
	ends := map[string]float64{}
	for _, r := range records {
		v := r.GetNewValue().AsMap()
		if state, ok := v["state"].(string); ok && state != "STARTED" {
			ends[state] = r.GetNewValue().GetFields()["empty_pages"].GetNumberValue()
		}
	}
	require.Equal(t, map[string]float64{"SUCCEEDED": 12, "CANCELED": 1}, ends)
	require.Empty(t, platformRecords(t.Context(), t, d, "audit.data.rollup_schedule.dispatched"))
	testDispatchLost(t, d, w, clk, scan)
	testDispatchFailure(t, d, w, scan)
}

func testDispatchLost(t *testing.T, d *testutil.DB, w *wiring, clk *clock.Fake, scan *audit.Round) {
	const q = `INSERT INTO rollup_schedule(id,tenant_id,state,minute,request_id,start_time,reconcile_at,next_attempt_at)
 VALUES (?,?,'disabled',10,?,?,?,?)`
	ctx := t.Context()
	id := idgen.New()
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, id.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec(q, idgen.New(), id, uuid.New(), clk.Now(), clk.Now(), clk.Now()).Error
	}))
	err := scan.RunStats(ctx, func(ctx context.Context, page func(int64, error)) (audit.RoundStats, error) {
		ids, err := w.due()(ctx)
		page(int64(len(ids)), err)
		require.NoError(t, err)
		require.Equal(t, []uuid.UUID{id}, ids)
		require.Len(t, platformRecords(ctx, t, d, "audit.data.rollup_schedule.dispatched"), 1)
		return w.rotate(ctx, "rollup-dispatch", 4, ids, func(ctx context.Context, tenant uuid.UUID) error {
			s, err := w.control.ClaimSchedule(ctx, tenant, true)
			if err != nil || s.ID == uuid.Nil {
				return biz.ErrUnavailable
			}
			clk.Advance(91 * time.Second)
			return w.control.SettleSchedule(ctx, s, rollup.Sync{}, nil)
		})
	})
	require.ErrorIs(t, err, pg.ErrScanLeaseLost)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	records := platformRecords(t.Context(), t, d, "audit.data.scan.rollup_dispatch")
	require.Len(t, records, 6)
	var failures int
	for _, r := range records {
		require.NotContains(t, r.String(), id.String())
		v := r.GetNewValue().AsMap()
		if v["state"] == "FAILED" {
			failures++
			require.Equal(t, float64(1), v["lost"])
			require.Equal(t, float64(1), v["failed"])
			require.Equal(t, float64(1), v["rows"])
		}
	}
	require.Equal(t, 1, failures)
}

func testDispatchFailure(t *testing.T, d *testutil.DB, w *wiring, scan *audit.Round) {
	// 用没有平台模式权限的账号核实发现失败，禁止进入任何租户工作。
	w.control.Platform = d.App
	err := scan.RunStats(t.Context(), func(ctx context.Context, page func(int64, error)) (audit.RoundStats, error) {
		ids, err := w.due()(ctx)
		page(int64(len(ids)), err)
		require.Empty(t, ids)
		return audit.RoundStats{}, err
	})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.NoError(t, scan.Close(t.Context()))
	records := platformRecords(t.Context(), t, d, "audit.data.scan.rollup_dispatch")
	require.Len(t, records, 8)
	for _, row := range records {
		values := row.GetNewValue().AsMap()
		if values["state"] == "FAILED" && values["lost"] == float64(0) {
			require.Equal(t, float64(1), values["errors"])
			require.Equal(t, float64(1), values["pages"])
			require.Equal(t, float64(0), values["empty_pages"])
			return
		}
	}
	t.Fatal("发现失败未记入停机审计")
}
