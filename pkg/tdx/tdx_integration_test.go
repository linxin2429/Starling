//go:build integration

package tdx_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
)

var (
	tdNode    *pkgtestutil.TDengine
	tdNetwork *testcontainers.DockerNetwork
	dbSeq     atomic.Int64
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	nw, err := network.New(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 TDengine 容器网络失败:", err)
		os.Exit(1)
	}
	td, err := pkgtestutil.StartTDengine(ctx, pkgtestutil.WithTDengineNetwork(nw, "td-main"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "启动 TDengine 失败:", errors.Join(err, nw.Remove(ctx)))
		os.Exit(1)
	}
	tdNode, tdNetwork = td, nw
	code := m.Run()
	if err := errors.Join(td.Terminate(ctx), nw.Remove(ctx)); err != nil {
		fmt.Fprintln(os.Stderr, "清理 TDengine 容器失败:", err)
		code = 1
	}
	os.Exit(code)
}

// newClient 创建客户端，并为测试创建独立的库（TEST-26）。
func newClient(t *testing.T, reg prometheus.Registerer) (*tdx.Client, string) {
	t.Helper()
	return newClientWithConfig(t, reg, testConfig(tdNode.Endpoint))
}

func testConfig(endpoint string) tdx.Config {
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{endpoint}
	cfg.User, cfg.Password = pkgtestutil.TDengineUser, pkgtestutil.TDenginePassword
	cfg.RetryBackoff = 10 * time.Millisecond
	return cfg
}

func newClientWithConfig(t *testing.T, reg prometheus.Registerer, cfg tdx.Config) (*tdx.Client, string) {
	t.Helper()
	c, err := tdx.Open(t.Context(), cfg, tdx.Deps{Registerer: reg})
	require.NoError(t, err)
	db := fmt.Sprintf("it_%d_%d", time.Now().UnixNano()%1_000_000, dbSeq.Add(1))
	_, err = c.EnsureDatabase(t.Context(), tdx.DatabaseOptions{
		Name: db, KeepDays: 30, DurationDays: 1, Replica: 1, CacheModel: tdx.CacheModelBoth,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = c.DB().ExecContext(context.Background(), "DROP DATABASE IF EXISTS `"+db+"`")
		_ = c.Close()
	})
	return c, db
}

func propTable(db string) tdx.SuperTable {
	return tdx.SuperTable{
		DB: db, Name: "prop_p1",
		Columns: []tdx.Column{
			{Name: "ts", Type: tdx.TypeTimestamp},
			{Name: "c_temp", Type: tdx.TypeDouble},
			{Name: "c_mode", Type: tdx.TypeInt},
			{Name: "c_label", Type: tdx.Varchar(16)},
		},
		Tags: deviceTags(),
	}
}

func eventTable(db string) tdx.SuperTable {
	return tdx.SuperTable{
		DB: db, Name: "event",
		Columns: []tdx.Column{
			{Name: "ts", Type: tdx.TypeTimestamp},
			{Name: "mid", Type: tdx.Varchar(32), PrimaryKey: true},
			{Name: "event_id", Type: tdx.Varchar(64)},
			{Name: "params", Type: tdx.Varchar(256)},
		},
		Tags: deviceTags(),
	}
}

func deviceTags() []tdx.Column {
	return []tdx.Column{
		{Name: "tenant_id", Type: tdx.Varchar(32)},
		{Name: "product_id", Type: tdx.Varchar(32)},
		{Name: "device_id", Type: tdx.Varchar(32)},
	}
}

type device struct {
	id, table string
	tags      []string
}

var (
	tenantID  = idgen.Compact(uuid.MustParse("0190f3c2-5b7e-7cc2-a1f4-d5e6f7a8b9c0"))
	productID = idgen.Compact(uuid.MustParse("0190f3c3-5a1b-7e2f-9c4d-8e6a1b2c3d4e"))
)

func newDevice(t *testing.T, prefix string) device {
	t.Helper()
	id := idgen.New()
	name, err := tdx.SubTableName(prefix, id)
	require.NoError(t, err)
	return device{id: idgen.Compact(id), table: name, tags: []string{tenantID, productID, idgen.Compact(id)}}
}

func scanCount(dst *int) func(*sql.Rows) error {
	return func(rows *sql.Rows) error {
		for rows.Next() {
			if err := rows.Scan(dst); err != nil {
				return err
			}
		}
		return nil
	}
}

func count(ctx context.Context, t *testing.T, c *tdx.Client, db, table string, from, to time.Time) int {
	t.Helper()
	var n int
	q := tdx.NewQuery(db, table).Select(tdx.Agg(tdx.AggCount, "")).Tenant(tenantID).TimeRange(from, to).Limit(1)
	require.NoError(t, c.Query(ctx, q, scanCount(&n)))
	return n
}

// metricValue 返回注册表中某计数器全部序列的合计值。
func metricValue(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			sum += m.GetCounter().GetValue()
		}
	}
	return sum
}

func TestSchemaLifecycle(t *testing.T) {
	c, db := newClient(t, nil)
	ctx := t.Context()

	info, err := c.DescribeDatabase(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, "ms", info.Precision)
	assert.Equal(t, tdx.CacheModelBoth, info.CacheModel)
	assert.Equal(t, 1, info.Replica)

	_, err = c.EnsureDatabase(ctx, tdx.DatabaseOptions{Name: db, Precision: "us"})
	require.ErrorIs(t, err, tdx.ErrDatabaseMismatch)

	st := propTable(db)
	added, err := c.EnsureSuperTable(ctx, st)
	require.NoError(t, err)
	assert.Empty(t, added)
	added, err = c.EnsureSuperTable(ctx, st) // 幂等
	require.NoError(t, err)
	assert.Empty(t, added)

	ev := eventTable(db)
	_, err = c.EnsureSuperTable(ctx, ev)
	require.NoError(t, err)
	cols, tags, err := c.DescribeSuperTable(ctx, db, "event")
	require.NoError(t, err)
	assert.True(t, cols[1].PrimaryKey, "复合主键列")
	assert.Len(t, tags, 3)

	// 加列与加宽：先 DESCRIBE 再比对，已存在的列跳过
	added, err = c.AddColumns(ctx, db, st.Name, []tdx.Column{
		{Name: "c_temp", Type: tdx.TypeDouble},
		{Name: "c_new", Type: tdx.TypeBigInt},
		{Name: "c_label", Type: tdx.Varchar(64)},
	})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"c_new", "c_label"}, added)
	cols, _, err = c.DescribeSuperTable(ctx, db, st.Name)
	require.NoError(t, err)
	assert.Contains(t, cols, tdx.Column{Name: "c_label", Type: tdx.Varchar(64)})

	// EnsureSuperTable 对已存在的表补齐缺失列
	st.Columns = append(st.Columns, tdx.Column{Name: "c_more", Type: tdx.TypeBool})
	added, err = c.EnsureSuperTable(ctx, st)
	require.NoError(t, err)
	assert.Equal(t, []string{"c_more"}, added)

	_, err = c.AddColumns(ctx, db, st.Name, []tdx.Column{{Name: "c_temp", Type: tdx.TypeInt}})
	require.ErrorIs(t, err, tdx.ErrSchemaConflict)
	added, err = c.AddColumns(ctx, db, st.Name, []tdx.Column{{Name: "c_label", Type: tdx.Varchar(8)}})
	require.NoError(t, err)
	assert.Empty(t, added, "现有 VARCHAR 更宽时不变更，也不会变窄")
	_, err = c.AddColumns(ctx, db, "no_such_stable", []tdx.Column{{Name: "c_x", Type: tdx.TypeInt}})
	require.ErrorIs(t, err, tdx.ErrSchemaMismatch)

	bad := propTable(db)
	bad.Tags = bad.Tags[:2]
	_, err = c.EnsureSuperTable(ctx, bad)
	require.ErrorIs(t, err, tdx.ErrSchemaConflict)
}

func TestWriteBatchAutoCreateAndQuery(t *testing.T) {
	reg := prometheus.NewRegistry()
	c, db := newClient(t, reg)
	ctx := t.Context()
	_, err := c.EnsureSuperTable(ctx, propTable(db))
	require.NoError(t, err)

	base := time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)
	if time.Since(base) > 20*24*time.Hour {
		base = time.Now().UTC().Truncate(time.Hour).Add(-24 * time.Hour)
	}
	devs := []device{newDevice(t, "p"), newDevice(t, "p"), newDevice(t, "p")}
	b := &tdx.Batch{
		DB: db, STable: "prop_p1", Kind: "prop",
		TagNames: []string{"tenant_id", "product_id", "device_id"},
		Columns:  []string{"ts", "c_temp", "c_mode", "c_label"},
	}
	for i, d := range devs {
		rows := make([][]any, 0, 60)
		for m := range 60 {
			rows = append(rows, []any{base.Add(time.Duration(m) * time.Minute), float64(i*100 + m), m % 3, "ok"})
		}
		b.Tables = append(b.Tables, tdx.TableRows{Name: d.table, Tags: d.tags, Rows: rows})
	}
	// 同一子表出现两次时合并；一行非法（超长）不影响其他行
	b.Tables = append(b.Tables, tdx.TableRows{Name: devs[0].table, Tags: devs[0].tags, Rows: [][]any{
		{base.Add(2 * time.Hour), 1.5, int64(7), "this label is too long"},
	}})
	res, err := c.WriteBatch(ctx, b)
	require.NoError(t, err)
	assert.Equal(t, 180, res.Rows)
	require.Len(t, res.Invalid, 1)
	require.ErrorIs(t, res.Invalid[0].Err, tdx.ErrInvalidData)
	require.ErrorIs(t, res.Invalid[0].Err, tdx.ErrValueTooLong)
	assert.Equal(t, devs[0].table, res.Invalid[0].Table)

	assert.Equal(t, 180, count(ctx, t, c, db, "prop_p1", base, base.Add(3*time.Hour)))
	assert.InDelta(t, 180, metricValue(t, reg, "iot_tdx_write_rows_total"), 0)
	assert.InDelta(t, 1, metricValue(t, reg, "iot_tdx_write_errors_total"), 0, "一行非法")
	n, err := testutil.GatherAndCount(reg, "iot_tdx_write_duration_seconds")
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	var tables int
	require.NoError(t, c.DB().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.ins_tables WHERE db_name = '"+db+"' AND stable_name = 'prop_p1'").
		Scan(&tables))
	assert.Equal(t, 3, tables, "USING … TAGS 自动建子表")

	t.Run("cursor", func(t *testing.T) {
		var got []time.Time
		var cursor *tdx.Cursor
		for page := 0; page < 10; page++ {
			q := tdx.NewQuery(db, devs[1].table).Select(tdx.Col("ts"), tdx.Col("c_temp")).
				Tenant(tenantID).Devices(devs[1].id).TimeRange(base, base.Add(time.Hour)).Limit(25)
			if cursor != nil {
				q.After(*cursor)
			}
			n := 0
			require.NoError(t, c.Query(ctx, q, func(rows *sql.Rows) error {
				for rows.Next() {
					var ts time.Time
					var v float64
					if err := rows.Scan(&ts, &v); err != nil {
						return err
					}
					got = append(got, ts)
					n++
				}
				return nil
			}))
			if n == 0 {
				break
			}
			cursor = &tdx.Cursor{TS: got[len(got)-1]}
		}
		require.Len(t, got, 60)
		assert.True(t, got[0].After(got[59]), "默认按 ts 倒序")
	})

	t.Run("group_by_tbname", func(t *testing.T) {
		q := tdx.NewQuery(db, "prop_p1").
			Select(tdx.TbName(), tdx.TimeBucket(time.Hour), tdx.Agg(tdx.AggCount, "")).
			Tenant(tenantID).Devices(devs[0].id, devs[2].id).TimeRange(base, base.Add(time.Hour)).
			GroupByTbname(time.Hour).Limit(10)
		rowsByTable := map[string]int64{}
		require.NoError(t, c.Query(ctx, q, func(rows *sql.Rows) error {
			for rows.Next() {
				var tb string
				var at time.Time
				var n int64
				if err := rows.Scan(&tb, &at, &n); err != nil {
					return err
				}
				assert.Equal(t, base.Truncate(time.Hour), at.UTC())
				rowsByTable[tb] += n
			}
			return nil
		}))
		assert.Equal(t, map[string]int64{devs[0].table: 60, devs[2].table: 60}, rowsByTable)
	})

	t.Run("interval_partition", func(t *testing.T) {
		q := tdx.NewQuery(db, "prop_p1").
			Select(tdx.TbName(), tdx.WStart(), tdx.Agg(tdx.AggAvg, "c_temp").As("avg_temp")).
			Tenant(tenantID).Devices(devs[0].id, devs[2].id).TimeRange(base, base.Add(time.Hour)).
			PartitionByTbname().Interval(30*time.Minute, 0, tdx.FillNull).SLimit(10).Limit(10)
		assert.Equal(t, tdx.QueryAgg, q.Kind())
		groups := map[string]int{}
		require.NoError(t, c.Query(ctx, q, func(rows *sql.Rows) error {
			for rows.Next() {
				var tb string
				var ws time.Time
				var avg sql.NullFloat64
				if err := rows.Scan(&tb, &ws, &avg); err != nil {
					return err
				}
				groups[tb]++
			}
			return nil
		}))
		assert.Equal(t, map[string]int{devs[0].table: 2, devs[2].table: 2}, groups)
	})

	t.Run("state_window_and_interp", func(t *testing.T) {
		q := tdx.NewQuery(db, devs[0].table).Select(tdx.WStart(), tdx.Col("c_mode"), tdx.Elapsed(time.Second)).
			Tenant(tenantID).TimeRange(base, base.Add(time.Hour)).StateWindow("c_mode").Limit(100)
		windows := 0
		require.NoError(t, c.Query(ctx, q, func(rows *sql.Rows) error {
			for rows.Next() {
				windows++
			}
			return nil
		}))
		assert.Equal(t, 60, windows, "c_mode 每分钟变化一次")

		qi := tdx.NewQuery(db, devs[0].table).Select(tdx.IRowTS(), tdx.Interp("c_temp")).
			Tenant(tenantID).TimeRange(base, base.Add(10*time.Minute)).Interp(30*time.Second, tdx.FillLinear).Limit(100)
		points := 0
		require.NoError(t, c.Query(ctx, qi, func(rows *sql.Rows) error {
			for rows.Next() {
				var ts time.Time
				var v sql.NullFloat64
				if err := rows.Scan(&ts, &v); err != nil {
					return err
				}
				points++
			}
			return nil
		}))
		// WHERE 只取 [0, 10m) 的原始数据，线性插值需要两侧都有值，因此点位为 0s、30s … 9m 共 19 个
		assert.Equal(t, 19, points)
	})

	t.Run("query_requires_three_elements", func(t *testing.T) {
		q := tdx.NewQuery(db, "prop_p1").Select(tdx.Col("c_temp")).TimeRange(base, base.Add(time.Hour)).Limit(1)
		require.ErrorIs(t, c.Query(ctx, q, func(*sql.Rows) error { return nil }), tdx.ErrInvalidQuery)
	})

	t.Run("drop_tables", func(t *testing.T) {
		require.NoError(t, c.DropTables(ctx, db, []string{devs[2].table, "p_not_exist"}))
		assert.Equal(t, 120, count(ctx, t, c, db, "prop_p1", base, base.Add(3*time.Hour)))
	})
}

func TestWriteBatchCompositeKeyIdempotent(t *testing.T) {
	c, db := newClient(t, nil)
	ctx := t.Context()
	_, err := c.EnsureSuperTable(ctx, eventTable(db))
	require.NoError(t, err)
	d := newDevice(t, "ev")
	ts := time.Now().UTC().Truncate(time.Millisecond)
	write := func(rows ...[]any) {
		t.Helper()
		_, err := c.WriteBatch(ctx, &tdx.Batch{
			DB: db, STable: "event", Kind: "event",
			TagNames: []string{"tenant_id", "product_id", "device_id"},
			Columns:  []string{"ts", "mid", "event_id", "params"},
			Tables:   []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: rows}},
		})
		require.NoError(t, err)
	}
	write([]any{ts, "m1", "e1", "{}"}, []any{ts, "m2", "e2", "{}"})
	write([]any{ts, "m1", "e1", `{"v":2}`}) // 重投：(ts, mid) 相同覆盖
	var n int
	q := tdx.NewQuery(db, d.table).Select(tdx.Agg(tdx.AggCount, "")).Tenant(tenantID).
		TimeRange(ts, ts.Add(time.Millisecond)).Limit(1)
	require.NoError(t, c.Query(ctx, q, scanCount(&n)))
	assert.Equal(t, 2, n)

	var params string
	require.NoError(t, c.DB().QueryRowContext(ctx,
		"SELECT params FROM `"+db+"`.`"+d.table+"` WHERE mid = 'm1'").Scan(&params))
	assert.JSONEq(t, `{"v":2}`, params)

	// 游标翻页：复合主键表用 (ts, mid)
	var mids []string
	qc := tdx.NewQuery(db, d.table).Select(tdx.Col("mid")).Tenant(tenantID).
		TimeRange(ts, ts.Add(time.Millisecond)).After(tdx.Cursor{TS: ts, KeyColumn: "mid", Key: "m2"}).Limit(10)
	require.NoError(t, c.Query(ctx, qc, func(rows *sql.Rows) error {
		for rows.Next() {
			var m string
			if err := rows.Scan(&m); err != nil {
				return err
			}
			mids = append(mids, m)
		}
		return nil
	}))
	assert.Equal(t, []string{"m1"}, mids)

	// 主键为空：整批被服务端拒绝
	_, err = c.WriteBatch(ctx, &tdx.Batch{
		DB: db, STable: "event", Kind: "event",
		TagNames: []string{"tenant_id", "product_id", "device_id"},
		Columns:  []string{"ts", "mid", "event_id", "params"},
		Tables:   []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: [][]any{{ts, nil, "e", "{}"}}}},
	})
	require.ErrorIs(t, err, tdx.ErrInvalidData)
}

// TestCompositeCursorAcrossDevices 验证多设备超级表查询用 (ts, mid) 游标翻页不漏行、不重复，
// 以及标签个数不符、类型非法只隔离对应子表或行。
func TestCompositeCursorAcrossDevices(t *testing.T) {
	c, db := newClient(t, nil)
	ctx := t.Context()
	_, err := c.EnsureSuperTable(ctx, eventTable(db))
	require.NoError(t, err)
	a, b, bad := newDevice(t, "ev"), newDevice(t, "ev"), newDevice(t, "ev")
	ts := time.Now().UTC().Truncate(time.Second)
	res, err := c.WriteBatch(ctx, &tdx.Batch{
		DB: db, STable: "event", Kind: "event",
		TagNames: []string{"tenant_id", "product_id", "device_id"},
		Columns:  []string{"ts", "mid", "event_id", "params"},
		Tables: []tdx.TableRows{
			{Name: a.table, Tags: a.tags, Rows: [][]any{
				{ts, "a1", "e", "{}"},
				{ts, "a2", "e", "{}"},
				{ts, "a3", "e", "{}"},
				{ts.Add(time.Millisecond), "a4", "e", "{}"},
				{ts, "a5", 1, "{}"}, // 类型非法：只隔离该行
			}},
			{Name: b.table, Tags: b.tags, Rows: [][]any{{ts, "b1", "e", "{}"}, {ts, "b2", "e", "{}"}}},
			{Name: bad.table, Tags: bad.tags[:2], Rows: [][]any{{ts, "x1", "e", "{}"}}}, // 标签个数不符：只隔离该子表
		},
	})
	require.NoError(t, err)
	assert.Equal(t, 6, res.Rows)
	require.Len(t, res.Invalid, 2)
	assert.Equal(t, 4, res.Invalid[0].Row)
	assert.Equal(t, bad.table, res.Invalid[1].Table)
	assert.Equal(t, -1, res.Invalid[1].Row)

	for _, order := range []tdx.Order{tdx.OrderDesc, tdx.OrderAsc} {
		var got []string
		var cursor *tdx.Cursor
		for range 10 {
			q := tdx.NewQuery(db, "event").Select(tdx.Col("ts"), tdx.Col("mid")).Tenant(tenantID).
				Devices(a.id, b.id).TimeRange(ts, ts.Add(time.Second)).WhereIn("event_id", "e", "f").
				OrderByKey(order, "mid").Limit(2)
			if cursor != nil {
				q.After(*cursor)
			}
			var last *tdx.Cursor
			require.NoError(t, c.Query(ctx, q, func(rows *sql.Rows) error {
				for rows.Next() {
					var rts time.Time
					var mid string
					if err := rows.Scan(&rts, &mid); err != nil {
						return err
					}
					got = append(got, mid)
					last = &tdx.Cursor{TS: rts, KeyColumn: "mid", Key: mid}
				}
				return nil
			}))
			if last == nil {
				break
			}
			cursor = last
		}
		want := []string{"a4", "b2", "b1", "a3", "a2", "a1"}
		if order == tdx.OrderAsc {
			want = []string{"a1", "a2", "a3", "b1", "b2", "a4"}
		}
		assert.Equal(t, want, got, "order=%d", order)
	}
}

func TestWriteBatchSchemaEvolution(t *testing.T) {
	c, db := newClient(t, nil)
	ctx := t.Context()
	st := propTable(db)
	_, err := c.EnsureSuperTable(ctx, st)
	require.NoError(t, err)
	d := newDevice(t, "p")
	ts := time.Now().UTC().Truncate(time.Millisecond)
	batch := func(cols []string, row ...any) *tdx.Batch {
		return &tdx.Batch{
			DB: db, STable: st.Name, Kind: "prop", TagNames: []string{"tenant_id", "product_id", "device_id"},
			Columns: cols, Tables: []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: [][]any{row}}},
		}
	}
	_, err = c.WriteBatch(ctx, batch([]string{"ts", "c_temp", "c_label"}, ts, 1.0, "a"))
	require.NoError(t, err)

	// 列不存在：ErrSchemaMismatch，补 DDL 后重试成功（TD-28）
	_, err = c.WriteBatch(ctx, batch([]string{"ts", "c_new"}, ts.Add(time.Second), int64(1)))
	require.ErrorIs(t, err, tdx.ErrSchemaMismatch)
	_, err = c.AddColumns(ctx, db, st.Name, []tdx.Column{{Name: "c_new", Type: tdx.TypeBigInt}})
	require.NoError(t, err)
	_, err = c.WriteBatch(ctx, batch([]string{"ts", "c_new"}, ts.Add(time.Second), int64(1)))
	require.NoError(t, err)

	// 加列后，缓存的旧语句（0x061B）自动重新 prepare
	_, err = c.AddColumns(ctx, db, st.Name, []tdx.Column{{Name: "c_other", Type: tdx.TypeInt}})
	require.NoError(t, err)
	_, err = c.WriteBatch(ctx, batch([]string{"ts", "c_temp", "c_label"}, ts.Add(2*time.Second), 2.0, "b"))
	require.NoError(t, err)

	// 加宽 VARCHAR 后，旧语句的列元数据过期，客户端复核后写入成功
	_, err = c.AddColumns(ctx, db, st.Name, []tdx.Column{{Name: "c_label", Type: tdx.Varchar(64)}})
	require.NoError(t, err)
	res, err := c.WriteBatch(ctx, batch([]string{"ts", "c_temp", "c_label"}, ts.Add(3*time.Second), 3.0,
		"a label longer than sixteen bytes"))
	require.NoError(t, err)
	assert.Empty(t, res.Invalid)

	// 早于 KEEP：NotBefore 过滤；不过滤时整批被拒绝
	old := time.Now().UTC().Add(-60 * 24 * time.Hour)
	b := batch([]string{"ts", "c_temp", "c_label"}, old, 1.0, "old")
	_, err = c.WriteBatch(ctx, b)
	require.ErrorIs(t, err, tdx.ErrExpired)
	b.NotBefore = time.Now().UTC().Add(-30 * 24 * time.Hour)
	res, err = c.WriteBatch(ctx, b)
	require.NoError(t, err)
	assert.Equal(t, 1, res.Expired)
	assert.Zero(t, res.Rows)
}

func TestPartialColumnWriteRetainsOtherColumns(t *testing.T) {
	c, db := newClient(t, nil)
	ctx := t.Context()
	st := propTable(db)
	_, err := c.EnsureSuperTable(ctx, st)
	require.NoError(t, err)
	d := newDevice(t, "p")
	ts := time.Now().UTC().Truncate(time.Millisecond)
	write := func(cols []string, row ...any) {
		t.Helper()
		_, err := c.WriteBatch(ctx, &tdx.Batch{
			DB: db, STable: st.Name, Kind: "prop", TagNames: []string{"tenant_id", "product_id", "device_id"},
			Columns: cols, Tables: []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: [][]any{row}}},
		})
		require.NoError(t, err)
	}
	read := func() (temp sql.NullFloat64, mode sql.NullInt32, label sql.NullString) {
		t.Helper()
		require.NoError(t, c.DB().QueryRowContext(ctx,
			"SELECT c_temp, c_mode, c_label FROM `"+db+"`.`"+d.table+"`").Scan(&temp, &mode, &label))
		return temp, mode, label
	}
	write([]string{"ts", "c_temp", "c_mode", "c_label"}, ts, 20.5, 1, "x")
	write([]string{"ts", "c_mode"}, ts, 2)
	temp, mode, label := read()
	assert.Equal(t, sql.NullFloat64{Float64: 20.5, Valid: true}, temp, "未列出的列保留原值")
	assert.Equal(t, sql.NullInt32{Int32: 2, Valid: true}, mode)
	assert.Equal(t, sql.NullString{String: "x", Valid: true}, label)

	write([]string{"ts", "c_temp", "c_mode", "c_label"}, ts, nil, 3, nil)
	temp, mode, label = read()
	assert.False(t, temp.Valid, "绑定 nil 的列被覆盖为 NULL")
	assert.Equal(t, int32(3), mode.Int32)
	assert.False(t, label.Valid)
}

func TestCheckerAndErrors(t *testing.T) {
	c, _ := newClient(t, nil)
	require.NoError(t, c.Checker().Check(t.Context()))

	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{tdNode.Endpoint}
	cfg.User, cfg.Password = pkgtestutil.TDengineUser, "wrong-password"
	cfg.ReconnectRetries = 1
	cfg.ReconnectInterval = 10 * time.Millisecond
	_, err := tdx.Open(t.Context(), cfg, tdx.Deps{})
	require.Error(t, err)
	code, ok := tdx.ServerCode(err)
	require.True(t, ok, "认证失败返回服务端错误码：%v", err)
	assert.Equal(t, int32(0x357), code)
	assert.False(t, errors.Is(err, tdx.ErrUnavailable), "认证失败不是瞬时错误")
}
