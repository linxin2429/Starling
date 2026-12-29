//go:build integration

package tdengine

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestTDengine(t *testing.T) {
	ctx := t.Context()
	node, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, node.Terminate(context.Background())) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{node.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	admin, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, admin.Close()) })
	_, err = admin.EnsureDatabase(ctx, tdx.DatabaseOptions{
		Name: "iot_d30", KeepDays: 30, DurationDays: 10,
		Replica: 1, CacheModel: tdx.CacheModelBoth,
	})
	require.NoError(t, err)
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
	t.Run("ddl", func(t *testing.T) { testTables(t, writer) })
	t.Run("latest", func(t *testing.T) { testLatest(t, writer, reader) })
}

func testTables(t *testing.T, c *tdx.Client) {
	ctx := t.Context()
	tables := Tables{Client: c}
	target := schema.Target{Database: "iot_d30", Stable: "absent"}
	_, _, err := tables.Describe(ctx, target)
	require.ErrorIs(t, err, schema.ErrTableMissing)
	target.Database = "missing_db"
	_, _, err = tables.Describe(ctx, target)
	require.ErrorIs(t, err, schema.ErrDatabaseMissing)
	names := []string{
		schema.Extension, schema.Commands, schema.Status, schema.Events, schema.Messages, schema.Connections,
		schema.DeviceLogs, schema.JobLogs, schema.OtaLogs,
	}
	for _, stable := range names {
		target := schema.Target{Database: "iot_d30", Stable: stable}
		p := schema.Plan{Target: target, Columns: schema.Fixed(stable)}
		require.NoError(t, tables.Ensure(ctx, p))
		require.NoError(t, tables.Ensure(ctx, p))
		cols, tags, err := tables.Describe(ctx, target)
		require.NoError(t, err)
		assert.Equal(t, p.Columns, cols)
		assert.Equal(t, schema.Tags(), tags)
		actual, actualTags, err := tables.Actual(ctx, target)
		require.NoError(t, err)
		assert.Equal(t, cols, actual)
		assert.Equal(t, tags, actualTags)
	}
	all, err := tables.Names(ctx, "iot_d30")
	require.NoError(t, err)
	assert.ElementsMatch(t, names, all)
}

func testLatest(t *testing.T, c *tdx.Client, r *tdx.Reader) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	key := schema.Key{TenantID: uuid.New(), ProductID: uuid.New()}
	target := schema.ProductTable("iot_d30", key)
	tables := Tables{Client: c}
	cols := []schema.Column{
		{Name: "ts", Kind: "TIMESTAMP"},
		{Name: "c_val", Kind: "FLOAT"},
		{Name: "c_obj__a", Kind: "INT"},
		{Name: "c_obj__b", Kind: "BOOL"},
		{Name: "c_time", Kind: "BIGINT"},
	}
	require.NoError(t, tables.Ensure(ctx, schema.Plan{Target: target, Columns: cols}))
	require.NoError(t, tables.Ensure(ctx, schema.Plan{
		Target:  schema.Target{Database: "iot_d30", Stable: schema.Extension},
		Columns: schema.Fixed(schema.Extension),
	}))
	req := LatestRequest{
		TenantID: key.TenantID, ProductID: key.ProductID, DeviceID: uuid.New(),
		Database: route.Database{Name: "iot_d30", KeepDays: 30}, Now: now,
		Directory: schema.Directory{
			"val": {ID: "val", Columns: []schema.Field{{Name: "c_val", Type: tsl.TypeFloat}}},
			"obj": {ID: "obj", Columns: []schema.Field{
				{Name: "c_obj__a", Field: "A", Type: tsl.TypeInt},
				{Name: "c_obj__b", Field: "B", Type: tsl.TypeBool},
			}},
			"time":    {ID: "time", Columns: []schema.Field{{Name: "c_time", Type: tsl.TypeDate}}},
			"missing": {ID: "missing", Columns: []schema.Field{{Name: "c_missing", Type: tsl.TypeDouble}}},
			"arr":     {ID: "arr", Ext: tsl.ExtJSON},
		},
	}
	values, err := Latest(ctx, r, req)
	require.NoError(t, err)
	require.Empty(t, values)
	checkColumns := func(count int, complete bool) {
		t.Helper()
		reads := Reads{Client: r}
		device := ingest.Device{TenantID: req.TenantID, ProductID: req.ProductID, DeviceID: req.DeviceID}
		history, err := reads.Load(ctx, device, req.Database, req.Directory, now)
		require.NoError(t, err)
		require.Len(t, history.Points, count)
		require.Equal(t, complete, history.AllColumns)
	}
	checkColumns(0, false)
	insertSamples(t, c, req, target)
	checkColumns(4, false)
	for _, handle := range []tdx.Querier{c, r} {
		all, err := Latest(ctx, handle, req)
		require.NoError(t, err)
		require.Len(t, all, 4)
		assert.Equal(t, 0.1, all["val"].Value.GetDoubleValue())
		assert.Equal(t, int64(123), all["time"].Value.GetIntValue())
		assert.JSONEq(t, `{"B":true}`, all["obj"].Value.GetJsonValue())
		assert.True(t, all["obj"].SampleTime.Equal(now.Add(5*time.Minute)))
		assert.JSONEq(t, "[2]", all["arr"].Value.GetJsonValue())
	}
	delete(req.Directory, "missing")
	checkColumns(4, true)
	t.Run("partial_expiry", func(t *testing.T) { testPartialExpiry(t, c, req) })
	req.TenantID = uuid.New()
	values, err = Latest(ctx, r, req)
	require.NoError(t, err)
	assert.Empty(t, values)
	req.Database.Name = "missing_db"
	_, err = Latest(ctx, r, req)
	require.ErrorIs(t, err, tdx.ErrDatabaseNotFound)
}

type expiryCatalog struct{ db route.Database }

func (c expiryCatalog) Select(context.Context, uuid.UUID, time.Time) (route.Database, error) {
	return c.db, nil
}

func (expiryCatalog) ForWrite(context.Context, schema.Key, int64, []string) (schema.Directory, error) {
	return schema.Directory{"val": {ID: "val", Columns: []schema.Field{{Name: "c_val", Type: tsl.TypeFloat}}}}, nil
}

func testPartialExpiry(t *testing.T, client *tdx.Client, req LatestRequest) {
	ctx := t.Context()
	clk := clock.NewFake(req.Now)
	catalog := expiryCatalog{db: req.Database}
	writer := ingest.Writer{
		Planner: ingest.Planner{Clock: clk, Routes: catalog, Schemas: catalog},
		Sink:    Writer{Client: client, Clock: clock.NewFake(req.Now.Add(2 * time.Millisecond))},
		Breaker: circuit.New(circuit.Options{Clock: clk, Failures: 2}), Gate: new(circuit.Gate), Timeout: 5 * time.Second,
	}
	req.DeviceID = idgen.New()
	req.Directory = schema.Directory{"val": req.Directory["val"]}
	cut := req.Now.Add(-29 * 24 * time.Hour)
	report := ingest.Message{
		Device:   ingest.Device{TenantID: req.TenantID, ProductID: req.ProductID, DeviceID: req.DeviceID},
		Received: req.Now, Mid: idgen.New(), Version: 1, Source: &ingest.Source{Epoch: idgen.New(), Sequence: 1},
		Points: []ingest.Point{
			{ID: "val", Time: cut.Add(time.Millisecond), Value: 7.25, Eligible: new(false)},
			{ID: "val", Time: cut.Add(time.Second), Value: 9.5, Eligible: new(false)},
		},
	}
	result := writer.Write(ctx, []ingest.Message{report})
	require.Equal(t, ingest.Expired, result[0].Outcome)
	require.Equal(t, 2, result[0].Discarded)
	require.False(t, result[0].RawFailed)
	before, err := Latest(ctx, client, req)
	require.NoError(t, err)
	require.Empty(t, before)

	// 接收时间提早一天，两个点在接收时均可保留。排队一天后，写入阶段的 2 ms 延迟只淘汰首点。
	report.Received = req.Now.Add(-24 * time.Hour)
	result = writer.Write(ctx, []ingest.Message{report})
	require.Zero(t, result[0].Discarded)
	require.Equal(t, ingest.Expired, result[0].Outcome)
	require.True(t, result[0].RawFailed)
	latest, err := Latest(ctx, client, req)
	require.NoError(t, err)
	require.Equal(t, 9.5, latest["val"].Value.GetDoubleValue())
}

func insertSamples(t *testing.T, c *tdx.Client, r LatestRequest, target schema.Target) {
	t.Helper()
	now := r.Now
	tags := []string{idgen.Compact(r.TenantID), idgen.Compact(r.ProductID), idgen.Compact(r.DeviceID)}
	insert := func(prefix, stable, kind string, cols []string, rows ...[]any) {
		result, err := c.WriteBatch(t.Context(), &tdx.Batch{
			DB: r.Database.Name, STable: stable, Kind: kind, TagNames: []string{"tenant_id", "product_id", "device_id"}, Columns: cols,
			Tables: []tdx.TableRows{{Name: prefix + "_" + idgen.Compact(r.DeviceID), Tags: tags, Rows: rows}},
		})
		require.NoError(t, err)
		require.Empty(t, result.Invalid)
	}
	insert("p", target.Stable, "prop", []string{"ts", "c_val", "c_obj__a", "c_time"}, []any{now, 0.1, 5, 123})
	insert("p", target.Stable, "prop", []string{"ts", "c_obj__b"}, []any{now.Add(5 * time.Minute), true})
	insert("px", schema.Extension, schema.Extension, []string{"ts", "mid", "prop_id", "value"},
		[]any{now, "00000000000000000000000000000001", "arr", "[1]"},
		[]any{now, "00000000000000000000000000000002", "arr", "[2]"})
}
