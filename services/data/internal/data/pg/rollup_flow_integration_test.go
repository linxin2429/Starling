//go:build integration

package pg_test

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/tdx"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/stage"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type rollupCatalog struct {
	query.Targets
	key schema.Key
	id  uuid.UUID
}

func (f rollupCatalog) Directory(_ context.Context, tenant, product uuid.UUID) (schema.Directory, error) {
	if tenant != f.key.TenantID || product != f.key.ProductID {
		return nil, biz.ErrPermissionDenied
	}
	return schema.Directory{"p": {ID: "p", Columns: []schema.Field{{Type: tsl.TypeInt, Name: "c_p"}}}}, nil
}

func (f rollupCatalog) Product(ctx context.Context, tenant, product uuid.UUID) (string, schema.Directory, error) {
	dir, err := f.Directory(ctx, tenant, product)
	return "prod01", dir, err
}

func (f rollupCatalog) Check(_ context.Context, g grant.Snapshot) (grant.Snapshot, error) {
	if g.TenantID != f.key.TenantID || !g.All() {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	g.CanDispatch = func() bool { return true }
	return g, nil
}

func (f rollupCatalog) CurrentTargets(_ context.Context, a query.Actor, s query.Selection) (query.TargetPage, error) {
	if a.TenantID != f.key.TenantID || !a.Scope.RequireCurrent {
		return query.TargetPage{}, biz.ErrPermissionDenied
	}
	if s.Enumerate && s.ProductKey != "prod01" || !s.Enumerate && (len(s.IDs) != 1 || s.IDs[0] != f.id) {
		return query.TargetPage{}, biz.ErrDeviceNotFound
	}
	d := query.Device{Target: query.Target{DeviceID: f.id, ProductID: f.key.ProductID}}
	return query.TargetPage{Items: []query.Device{d}}, nil
}

func (rollupCatalog) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return []route.Database{{Name: "iot_d30", KeepDays: 30}}, nil
}

func rollupBucket(t *testing.T) stage.Rollups {
	t.Helper()
	const prefix = "iot-exports/????????-????-????-????-????????????/data/rollup/*"
	store, err := pkgtest.StartSeaweedFSWithActions(t.Context(), []string{"Read:" + prefix, "Write:" + prefix}, "iot-exports")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Terminate(context.Background())) })
	cfg := oss.DefaultConfig()
	cfg.Endpoint, cfg.AccessKey, cfg.SecretKey = store.Endpoint, store.AppAccessKey, store.AppSecretKey
	client, err := oss.Open(cfg, oss.Deps{})
	require.NoError(t, err)
	bucket, err := client.Bucket("iot-exports")
	require.NoError(t, err)
	return stage.Rollups{Bucket: bucket}
}

func rollupTD(t *testing.T) (*tdx.Client, tdengine.Queries) {
	t.Helper()
	ctx := t.Context()
	node, err := pkgtest.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, node.Terminate(context.Background())) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{node.Endpoint}
	cfg.User, cfg.Password = pkgtest.TDengineUser, pkgtest.TDenginePassword
	admin, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, admin.Close()) })
	for _, name := range []string{"iot_d30", schema.RollupDatabase} {
		spec, ok := tdx.LookupDatabase(name)
		require.True(t, ok)
		_, err := admin.EnsureDatabase(ctx, tdx.DatabaseOptions{
			Name: name, KeepDays: spec.KeepDays,
			DurationDays: spec.DurationDays, Replica: 1, CacheModel: tdx.CacheModelBoth,
		})
		require.NoError(t, err)
	}
	cfg.User, cfg.Password = tdx.WriterAccount, rand.Text()+"aA1!"
	_, err = admin.CreateBusinessAccount(ctx, cfg.User, cfg.Password)
	require.NoError(t, err)
	writer, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, writer.Close()) })
	cfg.User, cfg.Password = tdx.ReaderAccount, rand.Text()+"aA1!"
	_, err = admin.CreateBusinessAccount(ctx, cfg.User, cfg.Password)
	require.NoError(t, err)
	reader, err := tdx.OpenReader(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reader.Close()) })
	return writer, tdengine.Queries{Reader: reader}
}

func (f rollupCatalog) seed(t *testing.T, w *tdx.Client, at time.Time, first int32) {
	t.Helper()
	tables := tdengine.Tables{Client: w}
	for _, name := range []string{schema.RollupHour, schema.RollupDay} {
		target := schema.Target{Database: schema.RollupDatabase, Stable: name}
		require.NoError(t, tables.Ensure(t.Context(), schema.Plan{Target: target, Columns: schema.Fixed(name)}))
	}
	raw := schema.ProductTable("iot_d30", f.key)
	require.NoError(t, tables.Ensure(t.Context(), schema.Plan{Target: raw, Columns: []schema.Column{
		{Name: "ts", Kind: "TIMESTAMP"}, {Name: "c_p", Kind: "INT"},
	}}))
	write, err := w.WriteBatch(t.Context(), &tdx.Batch{
		DB: raw.Database, STable: raw.Stable, Kind: "prop",
		TagNames: []string{"tenant_id", "product_id", "device_id"}, Columns: []string{"ts", "c_p"},
		Tables: []tdx.TableRows{{
			Name: "p_" + idgen.Compact(f.id),
			Tags: []string{idgen.Compact(f.key.TenantID), idgen.Compact(f.key.ProductID), idgen.Compact(f.id)},
			Rows: [][]any{{at, first}, {at.Add(15 * time.Minute), int32(6)}, {at.Add(2 * time.Hour), int32(20)}},
		}},
	})
	require.NoError(t, err)
	require.Empty(t, write.Invalid)
}

func testRollupFlow(t *testing.T, d *testutil.DB) {
	w, td := rollupTD(t)
	bucket := rollupBucket(t)
	j, _ := newJournal(t, d)
	api, proof, q := newCoverage(t, d, j)
	f := rollupCatalog{id: q.DeviceID, key: schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}}
	dir, err := f.Directory(t.Context(), q.TenantID, q.ProductID)
	require.NoError(t, err)
	require.NoError(t, proof.RegisterModel(t.Context(), f.key, 1, dir))
	start := rollup.Boundary(j.Clock.Now(), 24*time.Hour)
	ctx, c, plan, s, clk := newPlan(t, d, q.TenantID, q.ProductID, start)
	c.Catalog = api.Catalog
	proof.Clock, api.Clock = clk, clk
	clk.Advance(24*time.Hour + time.Duration(s.Minute)*time.Minute)
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", clk.Now()).Error)
	fireSchedule(ctx, t, c, s, clk.Now())
	// 只运行同起点的首个小时与日窗，其他小时保留到下一轮领取。
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, q.TenantID.String()), func(ctx context.Context) error {
		const deferWindows = `UPDATE rollup_window SET next_attempt_at=CASE WHEN window_start>? THEN ?
			WHEN granularity='day' THEN ? ELSE next_attempt_at END WHERE tenant_id=?`
		return d.App.Conn(ctx).Exec(deferWindows, start, clk.Now().Add(time.Hour),
			clk.Now().Add(3*time.Second), q.TenantID).Error
	}))
	f.seed(t, w, start, 40)
	v := query.NewVisibility(f, time.Second, clk)
	t.Cleanup(v.Close)
	ex := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: clk, Failures: 5}), nil)
	t.Cleanup(ex.Close)
	service := &query.Service{Clock: clk, Executor: ex, Visibility: v, Catalog: f, Routes: f, MaxBytes: 1 << 20}
	gate := func(id uuid.UUID) bool { return id == q.TenantID }
	reader := rollup.Reader{Query: service, Pointers: c, Store: td}
	compute := rollup.Compute{
		Internal: gate, Access: grant.Service{IAM: f, Visibility: v}, Windows: c,
		Query: service, Proofs: api, Raw: td, Stage: bucket,
	}
	writer := rollup.Writer{
		Internal: gate, Store: pg.BatchStore{Evidence: proof}, Stage: bucket,
		Products: f, Sink: tdengine.Writer{Client: w, Clock: clk},
	}
	// 第一代只有一页。其写请求已发出，尚未收到 TDengine 的答复时本代被整体拒绝。
	finishOldWrite := holdLastPage(ctx, t, compute, writer, f)
	f.seed(t, w, start, 4)
	clk.Advance(3 * time.Second)
	for range 8 {
		active, err := compute.Run(ctx, q.TenantID)
		require.NoError(t, err)
		did, err := writer.Run(ctx, q.TenantID)
		require.NoError(t, err)
		if !active && !did {
			break
		}
	}
	// 再让旧代最后的写入完成，核对物理复合键和读侧发布指针均不会被旧值覆盖。
	finishOldWrite()
	for _, tc := range []struct {
		kind  string
		count int64
		sum   float64
	}{{"hour", 2, 10}, {"day", 3, 30}} {
		r := rollup.Request{
			Actor: plan.Grant.Actor(), ProductID: q.ProductID, Devices: []uuid.UUID{q.DeviceID},
			Paths: []string{"p"}, Granularity: tc.kind, Range: query.Range{Start: start, End: start.Add(rollup.Step(tc.kind))},
		}
		series, err := reader.Read(ctx, r)
		require.NoError(t, err)
		require.Len(t, series, 1)
		require.Len(t, series[0].Points, 1)
		point := series[0].Points[0]
		require.Equal(t, rollup.OK, point.Quality)
		require.Equal(t, tc.count, point.Metric.Count)
		require.Equal(t, tc.sum, point.Metric.Total())
		require.EqualValues(t, 4, point.Metric.First)
		require.Equal(t, start.UnixMilli(), point.TS)
	}
	require.NoError(t, c.CleanupObjects(ctx, q.TenantID, bucket))
}

func holdLastPage(ctx context.Context, t *testing.T, compute rollup.Compute, writer rollup.Writer,
	catalog rollupCatalog,
) func() {
	t.Helper()
	tenant := catalog.key.TenantID
	active, err := compute.Run(ctx, tenant)
	require.NoError(t, err)
	require.True(t, active)
	b, err := writer.Store.ClaimBatch(ctx, tenant)
	require.NoError(t, err)
	require.Equal(t, "hour", b.Granularity)
	values, err := writer.Stage.Get(ctx, b)
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.EqualValues(t, 40, values[0].First)
	dir, err := catalog.Directory(ctx, tenant, b.ProductID)
	require.NoError(t, err)
	fields, err := rollup.Fields(dir, b.Paths)
	require.NoError(t, err)
	require.NoError(t, writer.Store.Confirm(ctx, b, rollup.ErrIntegrity))
	_, err = compute.Run(ctx, tenant)
	require.ErrorIs(t, err, rollup.ErrIntegrity)
	return func() {
		require.NoError(t, writer.Sink.WriteRollup(ctx, b, fields, values))
		require.ErrorIs(t, writer.Store.Confirm(ctx, b, nil), biz.ErrIngestPending)
	}
}
