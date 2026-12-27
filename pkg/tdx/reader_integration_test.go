//go:build integration

package tdx_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func TestReaderSelectiveAdapter(t *testing.T) {
	ctx := t.Context()
	writer, db := newClient(t, nil)
	_, err := writer.EnsureSuperTable(ctx, propTable(db))
	require.NoError(t, err)
	password := rand.Text() + "aA1!"
	created, err := writer.CreateBusinessAccount(ctx, tdx.ReaderAccount, password)
	require.NoError(t, err)
	require.True(t, created)
	exists, err := writer.HasBusinessAccount(ctx, tdx.ReaderAccount)
	require.NoError(t, err)
	require.True(t, exists, "验证非 super 且 SYSINFO 0")

	// 使用部署同一份配置，避免测试样例和生产拒绝规则逐渐分叉。
	adapter, err := testutil.StartTDengine(ctx,
		testutil.WithTDengineNetwork(tdNetwork, "td-select"),
		testutil.WithAdapterOnly("td-main:6030"),
		testutil.WithTaosAdapterConfig("../../deploy/tdengine/taosadapter-reader.toml"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, adapter.Terminate(context.Background())) })
	cfg := testConfig(adapter.Endpoint)
	cfg.User, cfg.Password = tdx.ReaderAccount, password
	reader, err := tdx.OpenReader(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	require.NoError(t, reader.ServerStatus(ctx))

	cols, err := reader.SuperTableColumns(ctx, db, "prop_p1")
	require.NoError(t, err)
	require.Equal(t, []string{"ts", "c_temp", "c_mode", "c_label"}, cols)
	cols, err = reader.SuperTableColumns(ctx, db, "absent")
	require.NoError(t, err)
	require.Empty(t, cols)

	// 同一凭据、同一查询语句仅在专用实例上被拒绝，验证配置实际生效。
	cfg.Endpoints = []string{tdNode.Endpoint}
	unrestricted, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unrestricted.Close()) })
	_, _, err = unrestricted.DescribeSuperTable(ctx, db, "prop_p1")
	require.NoError(t, err)
	cfg.Endpoints = []string{adapter.Endpoint}
	restricted, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restricted.Close()) })
	_, _, err = restricted.DescribeSuperTable(ctx, db, "prop_p1")
	require.Error(t, err)
}

func TestRawMetadata(t *testing.T) {
	ctx := t.Context()
	c, db := newClient(t, nil)
	_, err := c.EnsureSuperTable(ctx, eventTable(db))
	require.NoError(t, err)
	// 注入非平台名称和列类型，模拟结构被外部更改后的核对。
	_, err = c.DB().ExecContext(ctx, "CREATE STABLE "+db+".`Foo``Bar` "+
		"(ts TIMESTAMP, label NCHAR(40)) TAGS (site NCHAR(16))")
	require.NoError(t, err)
	names, err := c.SuperTables(ctx, db)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"event", "Foo`Bar"}, names)
	cols, tags, err := c.DescribeSuperTableRaw(ctx, db, "Foo`Bar")
	require.NoError(t, err)
	require.Equal(t, tdx.RawColumn{Name: "label", Type: "NCHAR", Length: 40}, cols[1])
	require.Equal(t, []tdx.RawColumn{{Name: "site", Type: "NCHAR", Length: 16}}, tags)
}

func TestQueryRowsSparseLatest(t *testing.T) {
	ctx := t.Context()
	c, db := newClient(t, nil)
	st := propTable(db)
	st.Columns = append(st.Columns, tdx.Column{Name: "c_max", Type: tdx.TypeBigInt}, tdx.Column{Name: "c_date", Type: tdx.TypeTimestamp})
	_, err := c.EnsureSuperTable(ctx, st)
	require.NoError(t, err)
	dev := newDevice(t, "p")
	ts := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Minute)
	second := ts.Add(time.Second)
	date := ts.Add(-time.Hour)
	result, err := c.WriteBatch(ctx, &tdx.Batch{
		DB: db, STable: st.Name, Kind: "prop",
		Columns: []string{"ts", "c_temp", "c_mode", "c_max", "c_date"}, TagNames: []string{"tenant_id", "product_id", "device_id"},
		Tables: []tdx.TableRows{{Name: dev.table, Tags: dev.tags, Rows: [][]any{
			{ts, 1.25, nil, int64(math.MaxInt64), date}, {second, nil, 42, int64(math.MaxInt64), nil},
		}}},
	})
	require.NoError(t, err)
	require.Empty(t, result.Invalid)
	require.Equal(t, 2, result.Affected)

	q := func() *tdx.Query {
		return tdx.NewQuery(db, dev.table).Tenant(tenantID).TimeRange(ts, ts.Add(time.Minute)).Limit(1)
	}
	type sample struct {
		temperature      float64
		mode             int
		t1, t2, date, t3 time.Time
	}
	query := q().Select(tdx.LastWithTime("c_temp", "t1")...).Select(tdx.LastWithTime("c_mode", "t2")...).
		Select(tdx.LastWithTime("c_date", "t3")...).WhereAnyNotNull("c_temp", "c_mode")
	values, done, err := tdx.QueryRows(ctx, c, query, func(rows *sql.Rows) (sample, error) {
		var v sample
		err := rows.Scan(&v.temperature, &v.t1, &v.mode, &v.t2, &v.date, &v.t3)
		return v, err
	})
	require.NoError(t, err)
	<-done
	require.Equal(t, []sample{{1.25, 42, ts, second, date, ts}}, values)

	sums, _, err := tdx.QueryRows(ctx, c, q().Select(tdx.SumDouble("c_max")), func(rows *sql.Rows) (float64, error) {
		var sum float64
		err := rows.Scan(&sum)
		return sum, err
	})
	require.NoError(t, err)
	require.Equal(t, []float64{float64(math.MaxInt64) * 2}, sums)
	for _, tt := range []struct {
		db, table, col string
		want           error
	}{
		{db, "absent", "ts", tdx.ErrTableNotFound},
		{db, dev.table, "absent", tdx.ErrColumnNotFound},
		{"absent", dev.table, "ts", tdx.ErrDatabaseNotFound},
	} {
		query := tdx.NewQuery(tt.db, tt.table).Select(tdx.Col(tt.col)).Tenant(tenantID).TimeRange(ts, ts.Add(time.Minute)).Limit(1)
		_, _, err := tdx.QueryRows(ctx, c, query, func(*sql.Rows) (int, error) { return 0, nil })
		require.ErrorIs(t, err, tt.want)
		require.ErrorIs(t, err, tdx.ErrSchemaMismatch)
	}
}
