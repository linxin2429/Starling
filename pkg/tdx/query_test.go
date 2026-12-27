package tdx

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

const (
	tid  = "0190f3c25b7e7cc2a1f4d5e6f7a8b9c0"
	dev1 = "0190f3c35a1b7e2f9c4d8e6a1b2c3d4e"
	dev2 = "0190f3c35a1b7e2f9c4d8e6a1b2c3d4f"
)

var (
	t0 = time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)
	t1 = t0.Add(24 * time.Hour)
)

func TestQueryBuild(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		q    *Query
		want string
		kind QueryKind
	}{
		{
			name: "raw",
			q: NewQuery("iot_d90", "event").Select(Col("ts"), Col("mid"), Col("event_id")).
				Tenant(tid).Devices(dev1).TimeRange(t0, t1).Limit(200),
			want: "SELECT `ts`, `mid`, `event_id` FROM `iot_d90`.`event` WHERE `tenant_id` = '" + tid +
				"' AND `device_id` IN ('" + dev1 + "') AND `ts` >= '2026-11-08T00:00:00.000Z'" +
				" AND `ts` < '2026-11-09T00:00:00.000Z' ORDER BY `ts` DESC LIMIT 200",
			kind: QueryRaw,
		},
		{
			name: "cursor_composite_asc",
			q: NewQuery("iot_d90", "event").Select(Col("ts"), Col("mid")).Tenant(tid).TimeRange(t0, t1).
				After(Cursor{TS: t0.Add(time.Hour), KeyColumn: "mid", Key: "m'1"}).OrderBy(OrderAsc).Limit(10),
			want: "SELECT `ts`, `mid` FROM `iot_d90`.`event` WHERE `tenant_id` = '" + tid +
				"' AND `ts` >= '2026-11-08T00:00:00.000Z' AND `ts` < '2026-11-09T00:00:00.000Z'" +
				" AND (`ts` > '2026-11-08T01:00:00.000Z' OR (`ts` = '2026-11-08T01:00:00.000Z' AND `mid` > 'm\\'1'))" +
				" ORDER BY `ts` ASC, `mid` ASC LIMIT 10",
			kind: QueryRaw,
		},
		{
			name: "cursor_ts_only",
			q: NewQuery("iot_d90", "p_"+dev1).Select(Col("ts")).Tenant(tid).Devices(dev1).TimeRange(t0, t1).
				After(Cursor{TS: t0.Add(time.Minute)}).Limit(10),
			want: "SELECT `ts` FROM `iot_d90`.`p_" + dev1 + "` WHERE `tenant_id` = '" + tid +
				"' AND `device_id` IN ('" + dev1 + "')" +
				" AND `ts` >= '2026-11-08T00:00:00.000Z' AND `ts` < '2026-11-09T00:00:00.000Z'" +
				" AND `ts` < '2026-11-08T00:01:00.000Z' ORDER BY `ts` DESC LIMIT 10",
			kind: QueryRaw,
		},
		{
			name: "interval_partition",
			q: NewQuery("iot_d90", "prop_x").
				Select(TbName(), WStart(), Agg(AggAvg, "c_temp").As("avg_temp"), Agg(AggMax, "c_temp")).
				Tenant(tid).Devices(dev1, dev2).TimeRange(t0, t1).PartitionByTbname().
				Interval(time.Hour, 0, FillNull).SLimit(100).Limit(1000),
			want: "SELECT tbname, _wstart, AVG(`c_temp`) AS `avg_temp`, MAX(`c_temp`) FROM `iot_d90`.`prop_x`" +
				" WHERE `tenant_id` = '" + tid + "' AND `device_id` IN ('" + dev1 + "', '" + dev2 + "')" +
				" AND `ts` >= '2026-11-08T00:00:00.000Z' AND `ts` < '2026-11-09T00:00:00.000Z'" +
				" PARTITION BY tbname INTERVAL(1h) FILL(NULL) SLIMIT 100 LIMIT 1000",
			kind: QueryAgg,
		},
		{
			name: "group_by_tbname",
			q: NewQuery("iot_d90", "event").Select(TbName(), TimeBucket(time.Minute), Agg(AggCount, "")).
				Tenant(tid).TimeRange(t0, t1).Where("product_id", OpEq, dev1).GroupByTbname(time.Minute).Limit(62505),
			want: "SELECT tbname, TIMETRUNCATE(`ts`, 1m), COUNT(*) FROM `iot_d90`.`event`" +
				" WHERE `tenant_id` = '" + tid + "' AND `ts` >= '2026-11-08T00:00:00.000Z'" +
				" AND `ts` < '2026-11-09T00:00:00.000Z' AND `product_id` = '" + dev1 + "'" +
				" GROUP BY tbname, TIMETRUNCATE(`ts`, 1m) LIMIT 62505",
			kind: QueryAgg,
		},
		{
			name: "interval_offset_utc8",
			q: NewQuery("iot_d90", "prop_x").Select(WStart(), Agg(AggSum, "c_energy")).Tenant(tid).
				TimeRange(t0, t1).Interval(24*time.Hour, 16*time.Hour, FillNone).Limit(400),
			want: "SELECT _wstart, SUM(`c_energy`) FROM `iot_d90`.`prop_x` WHERE `tenant_id` = '" + tid +
				"' AND `ts` >= '2026-11-08T00:00:00.000Z' AND `ts` < '2026-11-09T00:00:00.000Z'" +
				" INTERVAL(1d, 16h) FILL(NONE) LIMIT 400",
			kind: QueryAgg,
		},
		{
			name: "state_window",
			q: NewQuery("iot_d90", "prop_x").Select(WStart(), WEnd(), Col("c_run"), Elapsed(time.Second)).
				Tenant(tid).TimeRange(t0, t1).PartitionByTbname().StateWindow("c_run").SLimit(1).Limit(1000),
			want: "SELECT _wstart, _wend, `c_run`, ELAPSED(`ts`, 1s) FROM `iot_d90`.`prop_x` WHERE `tenant_id` = '" +
				tid + "' AND `ts` >= '2026-11-08T00:00:00.000Z' AND `ts` < '2026-11-09T00:00:00.000Z'" +
				" PARTITION BY tbname STATE_WINDOW(`c_run`) SLIMIT 1 LIMIT 1000",
			kind: QueryState,
		},
		{
			name: "interp",
			q: NewQuery("iot_d90", "prop_x").Select(IRowTS(), Interp("c_temp")).Tenant(tid).
				TimeRange(t0, t1).Interp(1500*time.Millisecond, FillLinear).Limit(100),
			want: "SELECT _irowts, INTERP(`c_temp`) FROM `iot_d90`.`prop_x` WHERE `tenant_id` = '" + tid +
				"' AND `ts` >= '2026-11-08T00:00:00.000Z' AND `ts` < '2026-11-09T00:00:00.000Z'" +
				" RANGE('2026-11-08T00:00:00.000Z', '2026-11-09T00:00:00.000Z') EVERY(1500a) FILL(LINEAR) LIMIT 100",
			kind: QueryInterp,
		},
		{
			name: "filters_and_last",
			q: NewQuery("iot_d90", "prop_x").Select(Agg(AggLast, "c_temp"), Agg(AggCount, "")).Tenant(tid).
				TimeRange(t0, t1).Where("c_mode", OpEq, 3).Where("c_label", OpNe, "a'b").
				Where("c_on", OpEq, true).Where("c_temp", OpGe, 1.5).Where("c_f", OpLt, float32(2)).
				Where("c_at", OpLe, t0).Limit(1),
			want: "SELECT LAST(`c_temp`), COUNT(*) FROM `iot_d90`.`prop_x` WHERE `tenant_id` = '" + tid +
				"' AND `ts` >= '2026-11-08T00:00:00.000Z' AND `ts` < '2026-11-09T00:00:00.000Z'" +
				" AND `c_mode` = 3 AND `c_label` != 'a\\'b' AND `c_on` = true AND `c_temp` >= 1.5 AND `c_f` < 2" +
				" AND `c_at` <= '2026-11-08T00:00:00.000Z' LIMIT 1",
			kind: QueryAgg,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := tt.q.Build()
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.kind, tt.q.Kind())
		})
	}
}

func TestQueryBuildRejects(t *testing.T) {
	t.Parallel()
	base := func() *Query {
		return NewQuery("iot_d90", "event").Select(Col("ts")).Tenant(tid).TimeRange(t0, t1).Limit(10)
	}
	tests := []struct {
		name string
		q    *Query
		want error
	}{
		{"no_tenant", NewQuery("iot_d90", "event").Select(Col("ts")).TimeRange(t0, t1).Limit(1), ErrInvalidQuery},
		{"no_range", NewQuery("iot_d90", "event").Select(Col("ts")).Tenant(tid).Limit(1), ErrInvalidQuery},
		{"no_limit", NewQuery("iot_d90", "event").Select(Col("ts")).Tenant(tid).TimeRange(t0, t1), ErrInvalidQuery},
		{"inverted_range", base().TimeRange(t1, t0), ErrInvalidQuery},
		{"no_select", NewQuery("iot_d90", "event").Tenant(tid).TimeRange(t0, t1).Limit(1), ErrInvalidQuery},
		{"bad_db", NewQuery("IOT", "event").Select(Col("ts")).Tenant(tid).TimeRange(t0, t1).Limit(1), ErrInvalidIdentifier},
		{"bad_table", NewQuery("iot", "e;v").Select(Col("ts")).Tenant(tid).TimeRange(t0, t1).Limit(1), ErrInvalidIdentifier},
		{"bad_col", base().Select(Col("a b")), ErrInvalidIdentifier},
		{"bad_alias", base().Select(Col("ts").As("A")), ErrInvalidIdentifier},
		{"bad_func", base().Select(Agg("SLEEP", "ts")), ErrInvalidQuery},
		{"bad_tenant", base().Tenant("x' OR '1'='1"), ErrInvalidQuery},
		{"bad_device", base().Devices("abc"), ErrInvalidQuery},
		{"partition_without_slimit", base().PartitionByTbname(), ErrInvalidQuery},
		{"slimit_without_partition", base().SLimit(10), ErrInvalidQuery},
		{"two_windows", base().Interval(time.Hour, 0, FillNone).StateWindow("c"), ErrInvalidQuery},
		{"group_with_window", base().GroupByTbname(time.Minute).Interval(time.Hour, 0, FillNone), ErrInvalidQuery},
		{"group_with_partition", base().GroupByTbname(time.Minute).PartitionByTbname().SLimit(1), ErrInvalidQuery},
		{"group_with_cursor", base().GroupByTbname(time.Minute).After(Cursor{TS: t0}), ErrInvalidQuery},
		{"bad_bucket", base().GroupByTbname(24 * time.Hour), ErrInvalidQuery},
		{"bad_bucket_column", base().Select(TimeBucket(time.Millisecond)), ErrInvalidQuery},
		{"bad_interval", base().Interval(time.Hour, time.Hour, FillNone), ErrInvalidQuery},
		{"bad_fill", base().Interval(time.Hour, 0, "VALUE"), ErrInvalidQuery},
		{"bad_state_col", base().StateWindow("C"), ErrInvalidIdentifier},
		{"bad_interp", base().Interp(0, FillLinear), ErrInvalidQuery},
		{"cursor_with_window", base().Interval(time.Hour, 0, FillNone).After(Cursor{TS: t0}), ErrInvalidQuery},
		{"cursor_without_ts", base().After(Cursor{}), ErrInvalidQuery},
		{"cursor_ts_only_no_device", base().After(Cursor{TS: t0}), ErrInvalidQuery},
		{"cursor_ts_only_multi_device", base().Devices(dev1, dev2).After(Cursor{TS: t0}), ErrInvalidQuery},
		{"cursor_bad_key", base().After(Cursor{TS: t0, KeyColumn: "M"}), ErrInvalidIdentifier},
		{"bad_filter_col", base().Where("A", OpEq, 1), ErrInvalidIdentifier},
		{"bad_filter_op", base().Where("a", "LIKE", 1), ErrInvalidQuery},
		{"bad_filter_value", base().Where("a", OpEq, []int{1}), ErrInvalidQuery},
		{"bad_elapsed", base().Select(Elapsed(time.Microsecond)), ErrInvalidQuery},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := tt.q.Build()
			assert.ErrorIs(t, err, tt.want)
		})
	}
}

func TestDurationLiteral(t *testing.T) {
	t.Parallel()
	for d, want := range map[time.Duration]string{
		48 * time.Hour: "2d", 90 * time.Minute: "90m", 2 * time.Hour: "2h", 1500 * time.Millisecond: "1500a",
		30 * time.Second: "30s",
	} {
		assert.Equal(t, want, durationLiteral(d))
	}
}

func TestClientQuery(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	db.results["FROM `iot_d90`.`event`"] = fakeResult{cols: []string{"n"}, rows: [][]driver.Value{{int64(3)}}}
	db.results["`iot_d90`.`missing`"] = fakeResult{err: taosErr(0x2603, "Table does not exist")}
	c := newTestClient(t, Deps{Clock: clock.NewFake(t0)}, db, &fakeWriter{})

	var n int64
	q := NewQuery("iot_d90", "event").Select(Agg(AggCount, "")).Tenant(tid).TimeRange(t0, t1).Limit(1)
	require.NoError(t, c.Query(t.Context(), q, func(rows *sql.Rows) error {
		for rows.Next() {
			if err := rows.Scan(&n); err != nil {
				return err
			}
		}
		return nil
	}))
	assert.Equal(t, int64(3), n)

	q2 := NewQuery("iot_d90", "missing").Select(Col("ts")).Tenant(tid).TimeRange(t0, t1).Limit(1)
	err := c.Query(t.Context(), q2, func(*sql.Rows) error { return nil })
	assert.ErrorIs(t, err, ErrSchemaMismatch)

	scanErr := errors.New("scan failed")
	err = c.Query(t.Context(), q, func(*sql.Rows) error { return scanErr })
	assert.ErrorIs(t, err, scanErr)
	err = c.Query(t.Context(), q, func(*sql.Rows) error { return taosErr(0x0019, "timeout") })
	assert.ErrorIs(t, err, ErrUnavailable)

	err = c.Query(t.Context(), NewQuery("iot_d90", "event"), func(*sql.Rows) error { return nil })
	assert.ErrorIs(t, err, ErrInvalidQuery)
}

// FuzzQueryBuild 断言：任意租户 ID、过滤字符串与游标主键下，生成的 SQL 不会出现未转义的引号（无注入）。
func FuzzQueryBuild(f *testing.F) {
	f.Add(tid, "abc", "m1")
	f.Add("x' OR 1=1 --", "it's", `\'`)
	f.Add(dev1, "\x00'", "'); DROP DATABASE iot_d90; --")
	f.Fuzz(func(t *testing.T, tenant, val, key string) {
		q := NewQuery("iot_d90", "event").Select(Col("ts")).Tenant(tenant).TimeRange(t0, t1).
			Where("c_label", OpEq, val).WhereIn("event_id", val, key).
			After(Cursor{TS: t0.Add(time.Hour), KeyColumn: "mid", Key: key}).Limit(10)
		sqlText, err := q.Build()
		if err != nil {
			if ValidateCompactID(tenant) == nil {
				t.Fatalf("合法租户被拒绝: %v", err)
			}
			return
		}
		// 去掉全部字符串字面量后，剩余部分不应再含引号或分号
		rest := stripLiterals(t, sqlText)
		if strings.ContainsAny(rest, "';") {
			t.Fatalf("SQL 结构被破坏: %q", sqlText)
		}
	})
}

// stripLiterals 去掉 SQL 中的单引号字面量（按反斜杠转义规则）。
func stripLiterals(t *testing.T, s string) string {
	t.Helper()
	var out strings.Builder
	in := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case in && c == '\\':
			i++
		case in && c == '\'':
			in = false
		case in:
		case c == '\'':
			in = true
		default:
			out.WriteByte(c)
		}
	}
	if in {
		t.Fatalf("字面量未闭合: %q", s)
	}
	return out.String()
}

func TestQueryPropertyAndPagingExpressions(t *testing.T) {
	t.Parallel()
	q := selectLabel().WhereIn("event_id", "a", "b'").
		WhereAnyNotNull("c_1", "c_2").WhereAnyNotNull("c_3").OrderByKey(OrderAsc, "mid")
	text, err := q.Build()
	require.NoError(t, err)
	require.Contains(t, text, "AND `event_id` IN ('a', 'b\\'')")
	require.Contains(t, text, "AND (`c_1` IS NOT NULL OR `c_2` IS NOT NULL) AND (`c_3` IS NOT NULL)")
	require.Contains(t, text, "ORDER BY `ts` ASC, `mid` ASC LIMIT 5")
	text, err = q.After(Cursor{TS: t0, KeyColumn: "mid", Key: "m1"}).Build()
	require.NoError(t, err)
	require.Contains(t, text, "AND `mid` > 'm1')) ORDER BY `ts` ASC, `mid` ASC")
	text, err = NewQuery("db", "prop").Select(LastWithTime("c_x", "t1")...).Select(SumDouble("c_n")).
		Tenant(tid).TimeRange(t0, t1).Limit(1).Build()
	require.NoError(t, err)
	require.Contains(t, text, "SELECT LAST(`c_x`), COLS(LAST(`c_x`), `ts` AS `t1`), SUM(CAST(`c_n` AS DOUBLE))")
	require.NotContains(t, text, "ORDER BY")
	for _, q := range []*Query{
		selectLabel().WhereIn("event_id"),
		selectLabel().WhereIn("a;drop", "ok"),
		selectLabel().WhereAnyNotNull(),
		selectLabel().WhereAnyNotNull("a", "1=1"),
		selectLabel().Select(LastWithTime("a", "bad`")...),
		selectLabel().Select(LastWithTime("unknown()", "a")...),
		selectLabel().Select(SumDouble("a; drop")),
		selectLabel().OrderByKey(OrderAsc, ""),
		selectLabel().OrderByKey(Order(2), "mid"),
		selectLabel().OrderByKey(OrderAsc, "mid").After(Cursor{TS: t0, KeyColumn: "other"}),
		selectLabel().OrderByKey(OrderAsc, "mid").Select(SumDouble("a")),
	} {
		_, err := q.Build()
		require.Error(t, err)
	}
}

func TestDatabaseSpecs(t *testing.T) {
	t.Parallel()
	specs := DatabaseSpecs()
	require.Len(t, specs, 7)
	for _, s := range specs {
		got, ok := LookupDatabase(s.Name)
		require.True(t, ok)
		require.Equal(t, s, got)
		device, ok := DatabaseForTier(s.Tier)
		require.Equal(t, s.Tier != "", ok)
		if ok {
			require.Equal(t, s, device)
		}
	}
	specs[0].Name = "edited"
	_, ok := LookupDatabase("edited")
	require.False(t, ok)
	_, ok = DatabaseForTier("d7")
	require.False(t, ok)
}
