//go:build integration

package tdengine

import (
	"context"
	"crypto/rand"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type queryFixture struct {
	Queries
	node   *testutil.TDengine
	writer *tdx.Client
	key    schema.Key
	device uuid.UUID
	hidden uuid.UUID
	now    time.Time
	db     route.Database
	dir    schema.Directory
}

func startQueryFixture(t *testing.T) queryFixture {
	t.Helper()
	ctx := t.Context()
	node, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, node.Terminate(context.Background())) })
	cfg := tdx.DefaultConfig()
	cfg.MaxOpenConns, cfg.MaxIdleConns = 32, 12
	cfg.Endpoints = []string{node.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	admin, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, admin.Close()) })
	for _, db := range []string{"iot_d30", "iot_d90", schema.TraceDatabase, schema.OpsDatabase, schema.RollupDatabase} {
		spec, ok := tdx.LookupDatabase(db)
		require.True(t, ok)
		_, err := admin.EnsureDatabase(ctx, tdx.DatabaseOptions{
			Name: db, KeepDays: spec.KeepDays, DurationDays: spec.DurationDays, Replica: 1, CacheModel: tdx.CacheModelBoth,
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
	return queryFixture{
		Queries: Queries{Reader: reader}, node: node, writer: writer, key: schema.Key{TenantID: idgen.New(), ProductID: idgen.New()}, device: idgen.New(),
		now: time.Now().UTC().Truncate(time.Hour).Add(-time.Hour),
		db:  route.Database{Name: "iot_d30", KeepDays: 30}, dir: fixtureDirectory(),
	}
}

func fixtureDirectory() schema.Directory {
	return schema.Directory{
		"Temp": {ID: "Temp", Columns: []schema.Field{{Name: "c_temp", Type: tsl.TypeFloat}}},
		"Huge": {ID: "Huge", Columns: []schema.Field{{Name: "c_huge", Type: tsl.TypeLong}}},
		"obj": {ID: "obj", Columns: []schema.Field{
			{Name: "c_obj__a", Field: "A", Type: tsl.TypeInt}, {Name: "c_obj__b", Field: "B", Type: tsl.TypeBool},
		}},
		"old:time": {ID: "old:time", Columns: []schema.Field{{Name: "c_time", Type: tsl.TypeDate}}},
		"label":    {ID: "label", Columns: []schema.Field{{Name: "c_label", Type: tsl.TypeText}}},
		"enum":     {ID: "enum", Columns: []schema.Field{{Name: "c_enum", Type: tsl.TypeEnum}}},
		"ratio":    {ID: "ratio", Columns: []schema.Field{{Name: "c_ratio", Type: tsl.TypeDouble}}},
		"count":    {ID: "count", Columns: []schema.Field{{Name: "c_count", Type: tsl.TypeInt}}},
		"offset":   {ID: "offset", Columns: []schema.Field{{Name: "c_offset", Type: tsl.TypeDouble}}},
		"missing":  {ID: "missing", Columns: []schema.Field{{Name: "c_missing", Type: tsl.TypeDouble}}},
		"arr":      {ID: "arr", Ext: tsl.ExtJSON}, "txt": {ID: "txt", Ext: tsl.ExtText},
	}
}

func (f queryFixture) put(t *testing.T, db, prefix, stable, kind string, cols []string, rows ...[]any) {
	t.Helper()
	result, err := f.writer.WriteBatch(t.Context(), &tdx.Batch{
		DB: db, STable: stable, Kind: kind, TagNames: []string{"tenant_id", "product_id", "device_id"}, Columns: cols,
		Tables: []tdx.TableRows{{
			Name: prefix + "_" + idgen.Compact(f.device),
			Tags: []string{idgen.Compact(f.key.TenantID), idgen.Compact(f.key.ProductID), idgen.Compact(f.device)}, Rows: rows,
		}},
	})
	require.NoError(t, err)
	require.Empty(t, result.Invalid)
}

func (f queryFixture) setup(t *testing.T) {
	t.Helper()
	tables := Tables{Client: f.writer}
	for _, db := range []string{"iot_d30", "iot_d90"} {
		cols := []schema.Column{
			{Name: "ts", Kind: "TIMESTAMP"},
			{Name: "c_temp", Kind: "FLOAT"},
			{Name: "c_enum", Kind: "INT"},
			{Name: "c_ratio", Kind: "DOUBLE"},
			{Name: "c_count", Kind: "INT"},
			{Name: "c_offset", Kind: "DOUBLE"},
			{Name: "c_obj__a", Kind: "INT"},
			{Name: "c_obj__b", Kind: "BOOL"},
			{Name: "c_huge", Kind: "BIGINT"},
			{Name: "c_time", Kind: "BIGINT"},
			{Name: "c_label", Kind: "VARCHAR", Width: 60},
		}
		require.NoError(t, tables.Ensure(t.Context(), schema.Plan{Target: schema.ProductTable(db, f.key), Columns: cols}))
		for _, stable := range []string{
			schema.Events, schema.Status, schema.Commands, schema.Extension, schema.DeviceLogs, schema.JobLogs, schema.OtaLogs,
		} {
			target := schema.Target{Database: db, Stable: stable}
			require.NoError(t, tables.Ensure(t.Context(), schema.Plan{Target: target, Columns: schema.Fixed(stable)}))
		}
	}
	f.upgradeTraces(t, tables)
	target := schema.ProductTable(f.db.Name, f.key)
	f.put(t, f.db.Name, "p", target.Stable, "prop", []string{"ts", "c_temp", "c_obj__a", "c_time", "c_huge", "c_label"},
		[]any{f.now, 0.1, 5, 123, int64(math.MaxInt64 - 4), "one"},
		[]any{f.now.Add(20 * time.Second), 0.3, 11, 456, int64(math.MaxInt64 - 1), "two"})
	f.put(t, f.db.Name, "p", target.Stable, "prop", []string{"ts", "c_obj__b"}, []any{f.now.Add(2 * time.Minute), true})
	f.put(t, f.db.Name, "p", target.Stable, "prop", []string{"ts", "c_enum", "c_ratio", "c_count", "c_offset"},
		[]any{f.now.Add(30 * time.Second), 2, 15.5, 1, -0.5})
	f.put(t, f.db.Name, "px", schema.Extension, schema.Extension, []string{"ts", "mid", "prop_id", "value"},
		[]any{f.now, "00000000000000000000000000000001", "arr", "[1]"},
		[]any{f.now, "00000000000000000000000000000002", "arr", "[2]"},
		[]any{f.now, "00000000000000000000000000000003", "txt", "hello"})
}

func TestQueryReader(t *testing.T) {
	f := startQueryFixture(t)
	f.setup(t)
	t.Run("property", f.rawQueries)
	t.Run("export", f.exportQueries)
	t.Run("aggregate", f.aggregateQueries)
	t.Run("trace", f.traceQueries)
	t.Run("trace-without-messages", f.traceWithoutMessages)
	t.Run("commands", f.traceCommands)
	t.Run("connection", f.traceConnections)
	t.Run("archives", f.deviceArchives)
	t.Run("gateway", f.gatewayTrace)
	t.Run("multi-database", f.mergeQueries)
	t.Run("raw-merge", f.rawMerged)
	t.Run("function-types", f.functionTypes)
	t.Run("tenant-budget", f.tenantBudget)
	t.Run("heavy-budget", f.heavyBudget)
	t.Run("freeze", f.freeze)
}

func (f queryFixture) rawQueries(t *testing.T) {
	origin := query.Origin{TenantID: f.key.TenantID, Target: query.Target{DeviceID: f.device, ProductID: f.key.ProductID}, Database: f.db}
	r := query.PropertyRead{
		Origin: origin, Columns: schema.Directory{"Temp": f.dir["Temp"], "missing": f.dir["missing"]},
		Page: query.Page{Range: query.Range{Start: f.now, End: f.now.Add(time.Hour)}, Ascending: true, Limit: 10}, MaxBytes: 2 << 20,
	}
	ctx := t.Context()
	rows, err := f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, map[string]any{"Temp": 0.1}, rows[0].Values)
	r.Columns = schema.Directory{"obj": f.dir["obj"]}
	rows, err = f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, query.JSON(`{"B":true}`), rows[2].Values["obj"])
	r.Extended = true
	r.Columns = schema.Directory{"arr": f.dir["arr"], "txt": f.dir["txt"]}
	rows, err = f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, "hello", rows[2].Values["txt"])
	r.After = query.Cursor{TS: f.now, MID: rows[0].MID}
	rows, err = f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, query.JSON("[2]"), rows[0].Values["arr"])
	values, err := f.Latest(ctx, origin, f.dir, f.now, nil)
	require.NoError(t, err)
	require.Equal(t, query.JSON("[2]"), values["arr"].Value)
	require.Equal(t, query.JSON(`{"B":true}`), values["obj"].Value)
	r.TenantID = idgen.New()
	rows, err = f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	r.Database.Name = "missing_db"
	_, err = f.Properties(ctx, r, nil)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func (f queryFixture) aggregateQueries(t *testing.T) {
	r := query.AggregateRead{
		TenantID: f.key.TenantID, ProductID: f.key.ProductID, DeviceIDs: []uuid.UUID{f.device}, Database: f.db,
		Range: query.Range{Start: f.now, End: f.now.Add(3 * time.Minute)}, Interval: time.Minute, Windows: 3,
		Functions: []query.Function{query.Count, query.Sum, query.Spread, query.Difference, query.TimeWeighted, query.Average},
	}
	for _, id := range []string{"Huge", "Temp", "missing", "old:time", "obj", "label"} {
		t.Run(id, func(t *testing.T) {
			tt := r
			tt.Column = f.dir[id].Columns[0]
			if id == "label" || id == "old:time" {
				tt.Functions = []query.Function{query.Count, query.First, query.Last}
			}
			rows, err := f.Aggregate(t.Context(), tt, nil)
			require.NoError(t, err)
			if id == "missing" {
				require.Empty(t, rows)
				return
			}
			require.Len(t, rows, 1)
			b := rows[0]
			require.Equal(t, f.device, b.DeviceID)
			require.EqualValues(t, 2, b.Count)
			require.Equal(t, f.now.UnixMilli(), b.TS)
			require.Equal(t, f.now.Add(20*time.Second).UnixMilli(), b.LastTS)
			switch id {
			case "Huge":
				require.Greater(t, b.Sum, float64(math.MaxInt64))
				require.EqualValues(t, math.MaxInt64-1, b.Last)
			case "Temp":
				require.Equal(t, 0.1, b.Min)
				require.Equal(t, 0.3, b.Max)
			case "label":
				require.Equal(t, "one", b.First)
				require.Equal(t, "two", b.Last)
			case "old:time":
				require.EqualValues(t, 123, b.First)
			}
		})
	}
	// 单设备子表直查仍强制隔离租户、产品，并把未建子表按无数据处理。
	for _, tc := range []struct {
		name string
		edit func(*query.AggregateRead)
	}{
		{"other-tenant", func(q *query.AggregateRead) { q.TenantID = idgen.New() }},
		{"other-product", func(q *query.AggregateRead) { q.ProductID = idgen.New() }},
		{"absent-device", func(q *query.AggregateRead) { q.DeviceIDs = []uuid.UUID{idgen.New()} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tt := r
			tt.Column = f.dir["Temp"].Columns[0]
			tc.edit(&tt)
			rows, err := f.Aggregate(t.Context(), tt, nil)
			require.NoError(t, err)
			require.Empty(t, rows)
		})
	}
}

func (f queryFixture) exportQueries(t *testing.T) {
	ctx := query.WithWorkload(t.Context(), query.Export)
	var repairs []schema.Target
	f.Repair = func(_ context.Context, target schema.Target) (int64, error) {
		repairs = append(repairs, target)
		return 1, nil
	}
	r := query.PropertyRead{
		Origin:  query.Origin{TenantID: f.key.TenantID, Target: query.Target{DeviceID: idgen.New(), ProductID: f.key.ProductID}, Database: f.db},
		Columns: schema.Directory{"Temp": f.dir["Temp"]},
		Page:    query.Page{Range: query.Range{Start: f.now, End: f.now.Add(time.Hour)}, Ascending: true, Limit: 10},
	}
	rows, err := f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.Empty(t, repairs)
	r.DeviceID = f.device
	rows, err = f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	r.Columns["missing"] = f.dir["missing"]
	_, err = f.Properties(ctx, r, nil)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	target := schema.ProductTable(f.db.Name, f.key)
	require.Equal(t, []schema.Target{target}, repairs)
	_, err = f.Aggregate(ctx, query.AggregateRead{
		TenantID: f.key.TenantID, ProductID: f.key.ProductID, DeviceIDs: []uuid.UUID{f.device}, Database: f.db,
		Column: f.dir["missing"].Columns[0], Range: r.Range, Interval: time.Hour, Windows: 1, Functions: []query.Function{query.Sum},
	}, nil)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Equal(t, []schema.Target{target, target}, repairs)
	r.Columns = schema.Directory{"arr": f.dir["arr"], "txt": f.dir["txt"]}
	r.Extended = true
	rows, err = f.Properties(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	r.ProductID = idgen.New()
	r.Columns = schema.Directory{"Temp": f.dir["Temp"]}
	r.Extended = false
	_, err = f.Properties(ctx, r, nil)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Len(t, repairs, 3)
	require.Equal(t, r.ProductID, repairs[2].Product.ProductID)
}
