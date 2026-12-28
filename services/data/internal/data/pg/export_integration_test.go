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
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/data/migrations"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type exportLease struct{ lro.Elector }

func (exportLease) FencingToken(context.Context) (uint64, error) { return 1, nil }

func testExport(t *testing.T, d *testutil.DB) {
	tenant := idgen.New()
	ctx, c, g := newControl(t, d, tenant)
	clk := clock.NewFake(clock.Real().Now().UTC().Truncate(time.Millisecond))
	c.Clock = clk
	g.Permissions = []string{export.Create, grant.Property}
	g.Version = 1
	g.CanDispatch = func() bool { return true }
	ex := &pg.Exports{Control: c, MaxActive: 1, MaxDaily: 1}
	ex.Service = &export.Service{Repo: ex, Clock: clk, Enabled: func(id uuid.UUID) bool { return id == tenant }}
	store, err := lro.NewStore(migrations.TaskTable, outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk}),
		lro.StoreOptions{Service: "data", Clock: clk, IDs: idgen.V7{}, OnTerminal: ex.OnTerminal, AfterTerminal: ex.AfterTerminal})
	require.NoError(t, err)
	ex.Tasks = store
	spec := export.Spec{Grant: g, Selection: export.Selection{
		ProductID: idgen.New(), Format: export.CSV, Source: export.Aggregate,
		Devices: []uuid.UUID{idgen.New()}, Paths: []string{"p"},
		Functions: []query.Function{query.Count}, IntervalNanos: time.Minute.Nanoseconds(),
		Range: query.Range{Start: clk.Now().Add(-time.Hour), End: clk.Now()},
	}}
	request := func(method string, param any) grant.Request {
		t.Helper()
		r, e := grant.NewRequest(g, method, uuid.New(), param)
		require.NoError(t, e)
		return r
	}
	r := request("create_export", spec.Selection)
	expired := spec
	expired.Grant.CanDispatch = func() bool { return false }
	_, err = ex.CreateExport(ctx, r, expired)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	task, err := ex.CreateExport(ctx, r, spec)
	require.NoError(t, err)
	replay, err := ex.CreateExport(ctx, r, spec)
	require.NoError(t, err)
	require.Equal(t, task, replay)
	r.Digest[0]++
	_, err = ex.CreateExport(ctx, r, spec)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	retry := request("create_export", spec.Selection)
	_, err = ex.CreateExport(ctx, retry, spec)
	require.ErrorIs(t, err, biz.ErrQuotaExceeded)

	got, err := ex.LoadSpec(ctx, tenant, task.ID)
	require.NoError(t, err)
	spec.Running = []string{} // JSON v2 将无元素切片规范化为数组。
	require.Equal(t, spec.Selection, got.Selection)
	require.Nil(t, got.Grant.CanDispatch)
	require.Equal(t, g.Permissions, got.Grant.Permissions)
	_, err = ex.LoadSpec(ctx, idgen.New(), task.ID)
	require.ErrorIs(t, err, biz.ErrExportTaskNotFound)
	other := g
	other.ID, other.Scope.DataScope = idgen.New(), principal.ScopeSelf
	_, err = ex.GetExport(ctx, other, task.ID)
	require.ErrorIs(t, err, biz.ErrExportTaskNotFound)
	rows, total, err := ex.ListExports(ctx, other, listing.Query{Page: listing.Page{Limit: 10}})
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, rows)
	cancel := request("cancel_export", task.ID)
	_, err = ex.CancelExport(ctx, other, cancel, task.ID)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	for _, pool := range []*db.DB{d.Writer, d.Platform} {
		require.Error(t, pool.Conn(ctx).Exec("SELECT permission FROM data_export_spec").Error)
	}
	issue := request("sign_export", task.ID)
	require.ErrorIs(t, ex.RecordIssue(ctx, issue, task), biz.ErrExportFileUnavailable)
	canceled, err := ex.CancelExport(ctx, g, cancel, task.ID)
	require.NoError(t, err)
	require.Equal(t, string(lro.StateCanceled), canceled.State)
	replay, err = ex.CancelExport(ctx, g, cancel, task.ID)
	require.NoError(t, err)
	require.Equal(t, canceled, replay)
	replay, err = ex.CancelExport(ctx, g, request("cancel_export", task.ID), task.ID)
	require.NoError(t, err)
	require.Equal(t, canceled, replay)
	_, err = ex.CreateExport(ctx, retry, spec)
	require.ErrorIs(t, err, biz.ErrQuotaExceeded)

	// 已取消任务释放活动名额，但不会返还当天消耗。UTC 跨日后可再次创建。
	clk.Advance(24 * time.Hour)
	next, err := ex.CreateExport(ctx, retry, spec)
	require.NoError(t, err)
	require.NotEqual(t, task.ID, next.ID)
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		tx := d.App.Conn(ctx)
		return tx.Exec("UPDATE data_export_spec SET selection='{}' WHERE tenant_id=? AND task_id=?", tenant, task.ID).Error
	}))
	_, err = ex.LoadSpec(ctx, tenant, task.ID)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)

	// 同一轮分别处理卡住与过期任务，后一轮才删去刚刚失败任务的授权与查询快照。
	cleaner, err := lro.NewCleaner(store, lro.NewPlatformLister(d.Platform), lro.NewTransactor(d.App),
		lro.CleanerOptions{Elector: exportLease{}, Audit: ex.AuditCleanup, OnDeleteExpired: pg.DeleteExportSpecs})
	require.NoError(t, err)
	clk.Advance(31 * 24 * time.Hour)
	stats, err := cleaner.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, lro.CleanupStats{Deleted: 1, Failed: 1}, stats)
	rows, total, err = ex.ListExports(ctx, g, listing.Query{Page: listing.Page{Limit: 10}})
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, next.ID, rows[0].ID)
	require.Equal(t, errorx.ReasonTimeout, rows[0].Reason)
	_, err = ex.CancelExport(ctx, g, request("cancel_export", next.ID), next.ID)
	require.ErrorIs(t, err, biz.ErrExportTaskFinished)
	_, err = ex.LoadSpec(ctx, tenant, next.ID)
	require.NoError(t, err)
	clk.Advance(31 * 24 * time.Hour)
	stats, err = cleaner.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, lro.CleanupStats{Deleted: 1}, stats)
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		var count int64
		err := d.App.Conn(ctx).Table("data_export_spec").Where("tenant_id=?", tenant).Count(&count).Error
		require.Zero(t, count)
		return err
	}))
}
