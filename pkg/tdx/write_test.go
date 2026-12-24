package tdx

import (
	"context"
	"database/sql/driver"
	"errors"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taosdata/driver-go/v3/common"
	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func propFields(labelLen int) []*commonstmt.StmtField {
	return []*commonstmt.StmtField{
		{Name: "ts", FieldType: common.TSDB_DATA_TYPE_TIMESTAMP, Bytes: 8},
		{Name: "c_temp", FieldType: common.TSDB_DATA_TYPE_DOUBLE, Bytes: 8},
		{Name: "c_mode", FieldType: common.TSDB_DATA_TYPE_INT, Bytes: 4},
		{Name: "c_label", FieldType: common.TSDB_DATA_TYPE_BINARY, Bytes: int32(labelLen + 2)},
	}
}

func propBatch(rows ...[]any) *Batch {
	return &Batch{
		DB: "iot_d90", STable: "prop_x", Kind: "prop",
		TagNames: []string{"tenant_id", "product_id", "device_id"},
		Columns:  []string{"ts", "c_temp", "c_mode", "c_label"},
		Tables:   []TableRows{{Name: "p_" + dev1, Tags: []string{tid, tid, dev1}, Rows: rows}},
	}
}

func TestInsertSQL(t *testing.T) {
	t.Parallel()
	assert.Equal(t,
		"INSERT INTO ? USING `iot_d90`.`prop_x` (`tenant_id`, `product_id`, `device_id`) TAGS (?, ?, ?)"+
			" (`ts`, `c_temp`, `c_mode`, `c_label`) VALUES (?, ?, ?, ?)",
		propBatch().insertSQL())
}

func TestBatchValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*Batch)
		want   error
	}{
		{"bad_db", func(b *Batch) { b.DB = "D" }, ErrInvalidIdentifier},
		{"bad_kind", func(b *Batch) { b.Kind = "" }, ErrInvalidIdentifier},
		{"no_tags", func(b *Batch) { b.TagNames = nil }, ErrInvalidSchema},
		{"no_ts", func(b *Batch) { b.Columns = []string{"c_temp", "ts"} }, ErrInvalidSchema},
		{"one_column", func(b *Batch) { b.Columns = []string{"ts"} }, ErrInvalidSchema},
		{"dup_column", func(b *Batch) { b.Columns = []string{"ts", "c_temp", "c_temp"} }, ErrInvalidSchema},
		{"tag_column_clash", func(b *Batch) { b.Columns = []string{"ts", "device_id"} }, ErrInvalidSchema},
		{"bad_column", func(b *Batch) { b.Columns = []string{"ts", "C"} }, ErrInvalidIdentifier},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b := propBatch()
			tt.mutate(b)
			assert.ErrorIs(t, b.validate(), tt.want)
		})
	}
	assert.NoError(t, propBatch().validate())
	assert.Equal(t, "invalid", labelDB("Bad"))
}

func TestConvertValue(t *testing.T) {
	t.Parallel()
	f := func(typ int8, bytes int32) *commonstmt.StmtField {
		return &commonstmt.StmtField{Name: "c", FieldType: typ, Bytes: bytes}
	}
	ts := time.Date(2026, 11, 8, 1, 2, 3, 4_000_000, time.UTC)
	tests := []struct {
		name  string
		v     any
		field *commonstmt.StmtField
		want  driver.Value
		ok    bool
	}{
		{"nil", nil, f(common.TSDB_DATA_TYPE_INT, 4), nil, true},
		{"time", ts, f(common.TSDB_DATA_TYPE_TIMESTAMP, 8), ts, true},
		{"millis", ts.UnixMilli(), f(common.TSDB_DATA_TYPE_TIMESTAMP, 8), ts, true},
		{"zero_time", time.Time{}, f(common.TSDB_DATA_TYPE_TIMESTAMP, 8), nil, false},
		{"bool", true, f(common.TSDB_DATA_TYPE_BOOL, 1), true, true},
		{"bool_from_int", 1, f(common.TSDB_DATA_TYPE_BOOL, 1), nil, false},
		{"int_from_int", 7, f(common.TSDB_DATA_TYPE_INT, 4), int32(7), true},
		{"int_from_float", float64(7), f(common.TSDB_DATA_TYPE_INT, 4), int32(7), true},
		{"int_fraction", 7.5, f(common.TSDB_DATA_TYPE_INT, 4), nil, false},
		{"int_overflow", int64(math.MaxInt32) + 1, f(common.TSDB_DATA_TYPE_INT, 4), nil, false},
		{"int_from_uint8", uint8(3), f(common.TSDB_DATA_TYPE_INT, 4), int32(3), true},
		{"bigint_from_int16", int16(-3), f(common.TSDB_DATA_TYPE_BIGINT, 8), int64(-3), true},
		{"bigint_from_int8", int8(-3), f(common.TSDB_DATA_TYPE_BIGINT, 8), int64(-3), true},
		{"bigint_from_int32", int32(9), f(common.TSDB_DATA_TYPE_BIGINT, 8), int64(9), true},
		{"bigint_from_uint16", uint16(9), f(common.TSDB_DATA_TYPE_BIGINT, 8), int64(9), true},
		{"bigint_from_uint32", uint32(9), f(common.TSDB_DATA_TYPE_BIGINT, 8), int64(9), true},
		{"bigint_from_uint", uint(9), f(common.TSDB_DATA_TYPE_BIGINT, 8), int64(9), true},
		{"bigint_uint64_overflow", uint64(math.MaxUint64), f(common.TSDB_DATA_TYPE_BIGINT, 8), nil, false},
		{"bigint_from_string", "1", f(common.TSDB_DATA_TYPE_BIGINT, 8), nil, false},
		{"float_from_double", 1.5, f(common.TSDB_DATA_TYPE_FLOAT, 4), float32(1.5), true},
		{"float_overflow", math.MaxFloat64, f(common.TSDB_DATA_TYPE_FLOAT, 4), nil, false},
		{"double_from_float32", float32(2.5), f(common.TSDB_DATA_TYPE_DOUBLE, 8), 2.5, true},
		{"double_from_int", 3, f(common.TSDB_DATA_TYPE_DOUBLE, 8), float64(3), true},
		{"varchar", "abc", f(common.TSDB_DATA_TYPE_BINARY, 5), "abc", true},
		{"varchar_too_long", "abcd", f(common.TSDB_DATA_TYPE_BINARY, 5), nil, false},
		{"varchar_bytes", []byte("ab"), f(common.TSDB_DATA_TYPE_BINARY, 5), []byte("ab"), true},
		{"varbinary_bytes_long", []byte("abcd"), f(common.TSDB_DATA_TYPE_VARBINARY, 5), nil, false},
		{"varchar_int", 1, f(common.TSDB_DATA_TYPE_BINARY, 5), nil, false},
		{"nchar_unsupported", "a", f(common.TSDB_DATA_TYPE_NCHAR, 10), nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := convertValue(tt.v, tt.field)
			if !tt.ok {
				assert.ErrorIs(t, err, ErrInvalidData)
				assert.Equal(t, strings.HasSuffix(tt.name, "_long"), errors.Is(err, ErrValueTooLong),
					"只有超长归为 ErrValueTooLong")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
	for _, v := range []any{"s", []byte("b"), true, time.Time{}, 1.0, 1, struct{}{}} {
		assert.NotEmpty(t, typeName(v))
	}
}

func TestBindData(t *testing.T) {
	t.Parallel()
	notBefore := t0
	tables := mergeTables([]TableRows{
		{Name: "p_a", Tags: []string{tid}, Rows: [][]any{
			{t0.Add(time.Minute), 1.0, 1, "ok"},
			{t0.Add(-time.Minute), 1.0, 1, "old"},    // 早于 notBefore
			{t0.Add(2 * time.Minute), "x", 1, "bad"}, // 类型非法
			{t0.Add(3 * time.Minute), 1.0, 1},        // 列数不符
		}},
		{Name: "p_e", Tags: []string{tid, tid}, Rows: [][]any{{t0, 1.0, 1, "x"}}},                   // 标签个数不符
		{Name: "p_b", Tags: []string{""}, Rows: [][]any{{t0, 1.0, 1, "x"}}},                         // 标签为空
		{Name: "P-C", Tags: []string{tid}, Rows: [][]any{{t0, 1.0, 1, "x"}}},                        // 表名非法
		{Name: "p_a", Tags: []string{tid}, Rows: [][]any{{t0.Add(4 * time.Minute), 2.0, nil, nil}}}, // 合并
		{Name: "p_d", Tags: []string{tid}, Rows: [][]any{{t0.Add(-time.Hour), 1.0, 1, "x"}}},        // 全部过期
	})
	data, res, tooLong := bindData(tables, 1, propFields(16), notBefore)
	assert.False(t, tooLong, "没有超长的行")
	require.Len(t, data, 1)
	assert.Equal(t, "p_a", data[0].TableName)
	assert.Equal(t, []driver.Value{tid}, data[0].Tags)
	assert.Len(t, data[0].Cols[0], 2)
	assert.Equal(t, []driver.Value{int32(1), nil}, data[0].Cols[2])
	assert.Equal(t, 2, res.Rows)
	assert.Equal(t, 2, res.Expired)
	require.Len(t, res.Invalid, 5)
	for _, inv := range res.Invalid {
		assert.ErrorIs(t, inv.Err, ErrInvalidData)
	}
	assert.Equal(t, InvalidRow{Table: "p_e", Row: -1}, InvalidRow{Table: res.Invalid[2].Table, Row: res.Invalid[2].Row})
	assert.Equal(t, InvalidRow{Table: "p_b", Row: -1}, InvalidRow{Table: res.Invalid[3].Table, Row: res.Invalid[3].Row})

	_, res, tooLong = bindData(tables[:1], 1, propFields(1), notBefore)
	assert.True(t, tooLong, "ok 超过 1 字节列宽")
	assert.Len(t, res.Invalid, 4)
}

func TestWriteBatchSuccessAndMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	w := &fakeWriter{fields: propFields(16)}
	c := newTestClient(t, Deps{Registerer: reg, Clock: clock.NewFake(t0)}, newFakeDB(), w)

	res, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}, []any{t0.Add(time.Second), 2.0, 2, "b"}))
	require.NoError(t, err)
	assert.Equal(t, 2, res.Rows)
	assert.Equal(t, 2, res.Affected)
	_, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "this is too long!"}, []any{t0, 1.0, 1, "ok"}))
	require.NoError(t, err)
	// 缓存语句校验出非法行时会丢弃语句、重新 prepare 复核一次（排除列元数据过期的可能）
	assert.Equal(t, 2, w.prepares)
	assert.InDelta(t, 3, testutil.ToFloat64(c.metrics.writeRows.WithLabelValues("iot_d90", "prop")), 0)
	assert.Equal(t, 1, w.dials)
	_, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "c"}))
	require.NoError(t, err)
	assert.Equal(t, 2, w.prepares, "同一 SQL 复用缓存语句")

	// 全部非法：不调用 exec
	before := w.execCount()
	res, err = c.WriteBatch(t.Context(), propBatch([]any{t0, "x", 1, "a"}))
	require.NoError(t, err)
	assert.Len(t, res.Invalid, 1)
	assert.Equal(t, before, w.execCount())
	assert.InDelta(t, 2, testutil.ToFloat64(c.metrics.writeErrors.WithLabelValues("iot_d90", "invalid")), 0)

	assert.NotErrorIs(t, res.Invalid[0].Err, ErrValueTooLong)
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.stmtCache.WithLabelValues("iot_d90", "miss")), 0)
	assert.InDelta(t, 3, testutil.ToFloat64(c.metrics.stmtCache.WithLabelValues("iot_d90", "hit")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.stmtPrepare.WithLabelValues("iot_d90", "miss")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.stmtPrepare.WithLabelValues("iot_d90", "refresh")), 0)
	_, err = c.WriteBatch(t.Context(), &Batch{DB: "Bad"})
	assert.ErrorIs(t, err, ErrInvalidIdentifier)
}

func TestWriteBatchRefreshesStaleStatement(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{fields: propFields(4)}
	c := newTestClient(t, Deps{Clock: clock.NewFake(t0)}, newFakeDB(), w)
	_, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "ab"}))
	require.NoError(t, err)

	// 加宽列后，缓存语句的元数据仍是旧长度：刷新后用新元数据复核
	w.setFields(propFields(32))
	res, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "longer than four"}))
	require.NoError(t, err)
	assert.Empty(t, res.Invalid)
	assert.Equal(t, 2, w.prepares)

	// 缓存语句返回 0x061B：重新 prepare 并重试
	w.execErr = []error{taosErr(0x061B, "Table schema is old")}
	_, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "ab"}))
	require.NoError(t, err)
	assert.Equal(t, 3, w.prepares)
}

func TestWriteBatchErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		prepErr  []error
		execErr  []error
		want     error
		prepares int
	}{
		{"schema_mismatch_on_prepare", []error{taosErr(0x2602, "Invalid column name")}, nil, ErrSchemaMismatch, 1},
		{"expired", nil, []error{taosErr(0x060B, "Timestamp data out of range")}, ErrExpired, 1},
		{"invalid_on_exec", nil, []error{taosErr(0x2653, "too long")}, ErrInvalidData, 1},
		{"unknown_error", nil, []error{errors.New("boom")}, errInternal, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := &fakeWriter{fields: propFields(16), prepErr: tt.prepErr, execErr: tt.execErr}
			c := newTestClient(t, Deps{Clock: clock.NewFake(t0)}, newFakeDB(), w)
			_, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}))
			assert.ErrorIs(t, err, tt.want)
			assert.Equal(t, tt.prepares, w.prepares)
		})
	}
}

func TestWriteBatchRetriesTransientErrors(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(t0)
	w := &fakeWriter{fields: propFields(16), execErr: []error{
		taosErr(0x000B, "Unable to establish connection"),
		taosErr(0x090C, "Sync not leader"),
	}}
	c := newTestClient(t, Deps{Clock: clk}, newFakeDB(), w)

	done := make(chan error, 1)
	go func() {
		_, err := c.WriteBatch(context.Background(), propBatch([]any{t0, 1.0, 1, "a"}))
		done <- err
	}()
	for range 2 {
		require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
		clk.Advance(c.cfg.RetryMaxBackoff)
	}
	require.NoError(t, <-done)
	assert.Equal(t, 1, w.execCount())
	assert.InDelta(t, 2, testutil.ToFloat64(c.metrics.stmtPrepare.WithLabelValues("iot_d90", "refresh")), 0)
	assert.Zero(t, testutil.ToFloat64(c.metrics.writeErrors.WithLabelValues("iot_d90", "transient")),
		"重试成功的瞬时错误不计数")
}

func TestWriteBatchRetriesExhausted(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(t0)
	w := &fakeWriter{fields: propFields(16)}
	for range 10 {
		w.execErr = append(w.execErr, taosErr(0x0019, "timeout"))
	}
	c := newTestClient(t, Deps{Clock: clk}, newFakeDB(), w)
	done := make(chan error, 1)
	go func() {
		_, err := c.WriteBatch(context.Background(), propBatch([]any{t0, 1.0, 1, "a"}))
		done <- err
	}()
	for range c.cfg.WriteRetries {
		require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
		clk.Advance(c.cfg.RetryMaxBackoff)
	}
	assert.ErrorIs(t, <-done, ErrUnavailable)
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.writeErrors.WithLabelValues("iot_d90", "transient")), 0,
		"瞬时错误重试耗尽按批计一次")
	assert.Equal(t, 1, testutil.CollectAndCount(c.metrics.writeDuration), "失败批次的耗时也计入直方图")
}

func TestWriteBatchCanceledDuringBackoff(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(t0)
	w := &fakeWriter{fields: propFields(16), execErr: []error{taosErr(0x0019, "timeout")}}
	c := newTestClient(t, Deps{Clock: clk}, newFakeDB(), w)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := c.WriteBatch(ctx, propBatch([]any{t0, 1.0, 1, "a"}))
		done <- err
	}()
	require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	cancel()
	assert.ErrorIs(t, <-done, context.Canceled)
}

func TestWriteBatchDialFailureAndDeadConn(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(t0)
	w := &fakeWriter{fields: propFields(16), dialErr: taosErr(0x000B, "Unable to establish connection")}
	c := newTestClient(t, Deps{Clock: clk}, newFakeDB(), w)
	c.cfg.WriteRetries = 0
	_, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}))
	assert.ErrorIs(t, err, ErrUnavailable)

	// 连接失效：归还时关闭，下次取用重新拨号
	w.dialErr = nil
	_, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}))
	require.NoError(t, err)
	w.mu.Lock()
	w.dead = true
	w.mu.Unlock()
	w.execErr = []error{taosErr(0x0019, "timeout")}
	_, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}))
	assert.ErrorIs(t, err, ErrUnavailable)
	w.mu.Lock()
	w.dead = false
	dialsBefore := w.dials
	w.mu.Unlock()
	_, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}))
	require.NoError(t, err)
	assert.Greater(t, w.dials, dialsBefore)
}

func TestWriteBatchAfterClose(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{fields: propFields(16)}
	c := newTestClient(t, Deps{}, newFakeDB(), w)
	_, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}))
	require.NoError(t, err)
	require.NoError(t, c.Close())
	assert.Positive(t, w.closedCnt, "关闭时关闭空闲写连接")
	_, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "a"}))
	assert.ErrorIs(t, err, ErrClosed)
}

func TestWriteBatchConcurrent(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{fields: propFields(16)}
	cfg := DefaultConfig()
	cfg.Endpoints = []string{"127.0.0.1:6041"}
	cfg.User = "root"
	cfg.WriteConnsPerDB = 3
	c, err := newInjectedClient(cfg, Deps{}, newFakeDB(), w.dial)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	errs := make(chan error, 20)
	for i := range 20 {
		go func() {
			_, err := c.WriteBatch(context.Background(), propBatch([]any{t0.Add(time.Duration(i) * time.Second), 1.0, 1, "a"}))
			errs <- err
		}()
	}
	for range 20 {
		require.NoError(t, <-errs)
	}
	assert.Equal(t, 20, w.execCount())
	assert.Equal(t, 1, w.dials, "同一条语句的全部写入只取一条连接")
	assert.Equal(t, 1, w.prepares)
}

func TestWriteBatchContextInterruptsExec(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{fields: propFields(16), blockExec: make(chan struct{})}
	c := newTestClient(t, Deps{}, newFakeDB(), w)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := c.WriteBatch(ctx, propBatch([]any{t0, 1.0, 1, "a"}))
		done <- err
	}()
	require.Eventually(t, func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.prepares > 0
	}, 5*time.Second, time.Millisecond)
	cancel()
	err := <-done
	assert.ErrorIs(t, err, context.Canceled)
	assert.Positive(t, w.closedCnt, "中断时关闭写连接")
}

// TestWriteBatchCachedStatementInvalidRows 断言：缓存语句校验出类型非法的行时不重新 prepare，
// 校验出超长的行时只在当前会话上重新 prepare 一次复核，结果都不是整批失败。
func TestWriteBatchCachedStatementInvalidRows(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{fields: propFields(4)}
	c := newTestClient(t, Deps{Clock: clock.NewFake(t0)}, newFakeDB(), w)
	_, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "ab"}))
	require.NoError(t, err)

	res, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "ok"}, []any{t0, 1.0, "bad", "ok"}))
	require.NoError(t, err)
	assert.Equal(t, 1, res.Rows)
	require.Len(t, res.Invalid, 1)
	assert.Equal(t, 1, w.prepares, "类型非法与列宽无关，不触发复核")

	res, err = c.WriteBatch(t.Context(), propBatch([]any{t0, 1.0, 1, "ok"}, []any{t0, 1.0, 1, "too long"}))
	require.NoError(t, err)
	assert.Equal(t, 1, res.Rows)
	require.Len(t, res.Invalid, 1)
	assert.ErrorIs(t, res.Invalid[0].Err, ErrValueTooLong)
	assert.Equal(t, 2, w.prepares, "超长时复核一次，列宽未变则仍判为非法")
	assert.Equal(t, 3, w.execCount())
}

// TestWriteBatchConcurrentInvalidRows 断言：多会话并发且每批都含非法行时，不返回错误，prepare 次数有上界。
func TestWriteBatchConcurrentInvalidRows(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		bad         []any
		maxPrepares int
	}{
		// 类型非法：同一条语句只 prepare 一次
		{"type_mismatch", []any{t0, 1.0, "bad", "ok"}, 1},
		// 超长：每批最多在当前会话上复核一次
		{"too_long", []any{t0, 1.0, 1, "this value is far too long"}, 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := &fakeWriter{fields: propFields(16)}
			cfg := DefaultConfig()
			cfg.Endpoints = []string{"127.0.0.1:6041"}
			cfg.User = "root"
			cfg.WriteConnsPerDB = 4
			c, err := newInjectedClient(cfg, Deps{}, newFakeDB(), w.dial)
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })

			const batches = 200
			var invalid atomic.Int64
			errs := make(chan error, batches)
			for i := range batches {
				go func() {
					res, err := c.WriteBatch(context.Background(),
						propBatch([]any{t0.Add(time.Duration(i) * time.Second), 1.0, 1, "ok"}, tt.bad))
					if err == nil && res.Rows == 1 {
						invalid.Add(int64(len(res.Invalid)))
					}
					errs <- err
				}()
			}
			for range batches {
				require.NoError(t, <-errs)
			}
			assert.Equal(t, int64(batches), invalid.Load())
			assert.Equal(t, batches, w.execCount())
			w.mu.Lock()
			defer w.mu.Unlock()
			assert.LessOrEqual(t, w.prepares, tt.maxPrepares)
		})
	}
}

// TestWriteBatchRefreshForcesFreshStatement 验证固定会话中的过期语句会刷新，刷新次数有上界。
func TestWriteBatchRefreshForcesFreshStatement(t *testing.T) {
	t.Parallel()
	w := &fakeWriter{fields: propFields(16)}
	cfg := DefaultConfig()
	cfg.Endpoints = []string{"127.0.0.1:6041"}
	cfg.User = "root"
	cfg.WriteConnsPerDB = 2
	c, err := newInjectedClient(cfg, Deps{}, newFakeDB(), w.dial)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	b := propBatch([]any{t0, 1.0, 1, "a"})
	_, err = c.WriteBatch(t.Context(), b)
	require.NoError(t, err)
	require.Equal(t, 1, w.prepares)

	// 缓存语句返回服务端拒绝：刷新一次后用新语句成功
	w.mu.Lock()
	w.execErr = []error{taosErr(0x2653, "too long")}
	w.mu.Unlock()
	_, err = c.WriteBatch(t.Context(), b)
	require.NoError(t, err)
	assert.Equal(t, 2, w.prepares)

	// 新语句同样被拒绝：返回真实类别，不再刷新
	w.mu.Lock()
	w.execErr = []error{taosErr(0x2653, "too long"), taosErr(0x2653, "too long")}
	w.mu.Unlock()
	_, err = c.WriteBatch(t.Context(), b)
	require.ErrorIs(t, err, ErrInvalidData)
	assert.Equal(t, 3, w.prepares)
}

func TestValueTooLongBytes(t *testing.T) {
	t.Parallel()
	c := newTestClient(t, Deps{}, newFakeDB(), &fakeWriter{fields: propFields(3)})
	result, err := c.WriteBatch(t.Context(), propBatch([]any{t0, 1, 1, "温度"}))
	require.NoError(t, err)
	require.Len(t, result.Invalid, 1)
	cause := result.Invalid[0].Err
	require.ErrorIs(t, cause, ErrValueTooLong)
	require.ErrorIs(t, cause, ErrInvalidData)
	fields := errorx.From(cause).Metadata()
	require.Equal(t, "c_label", fields["column"])
	require.Equal(t, "6", fields["length"])
	require.Equal(t, "3", fields["width"])
}
