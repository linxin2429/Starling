package tdx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReaderBoundary(t *testing.T) {
	t.Parallel()
	cfg := validConfig()
	cfg.Endpoints = []string{"127.0.0.1:1"}
	cfg.User = WriterAccount
	_, err := OpenReader(t.Context(), cfg, Deps{}, WithLazyConnect())
	require.Error(t, err)
	cfg.User = ReaderAccount
	r, err := OpenReader(t.Context(), cfg, Deps{}, WithLazyConnect())
	require.NoError(t, err)
	require.Zero(t, r.db.Stats().OpenConnections)
	require.Equal(t, 1, r.probe.Stats().MaxOpenConnections)
	for _, method := range []string{"DB", "Query", "Exec", "WriteBatch", "EnsureSuperTable", "DescribeSuperTable", "DropTables"} {
		_, ok := reflect.TypeFor[*Reader]().MethodByName(method)
		require.False(t, ok, method)
	}
	require.NoError(t, r.Close())
	require.ErrorIs(t, r.ServerStatus(t.Context()), ErrClosed)
	require.ErrorIs(t, r.ServerStatus(t.Context()), ErrClosed)
	cfg.User = WriterAccount
	c, err := Open(t.Context(), cfg, Deps{}, WithLazyConnect())
	require.NoError(t, err)
	require.Zero(t, c.DB().Stats().OpenConnections)
	require.Empty(t, c.pools)
	require.NoError(t, c.Close())
	cfg.User, cfg.Endpoints = ReaderAccount, nil
	_, err = OpenReader(t.Context(), cfg, Deps{}, WithLazyConnect())
	require.Error(t, err)
}

func selectLabel() *Query {
	return NewQuery("iot_d90", "prop").Select(Col("c_label")).Tenant(tid).TimeRange(t0, t1).Limit(5)
}

func TestQueryRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := newFakeDB()
	db.results["c_label"] = fakeResult{cols: []string{"c_label"}, rows: [][]driver.Value{{"甲"}, {"乙"}}}
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	r := &Reader{queryEngine: c.queryEngine}
	for _, handle := range []Querier{c, r} {
		got, done, err := QueryRows(ctx, handle, selectLabel(), scanName)
		require.NoError(t, err)
		require.Equal(t, []string{"甲", "乙"}, got)
		<-done
		require.Zero(t, c.db.Stats().InUse)
	}
	_, done, err := QueryRows(ctx, nil, selectLabel(), scanName)
	require.ErrorIs(t, err, ErrInvalidQuery)
	<-done
	_, _, err = QueryRows(ctx, r, NewQuery("iot_d90", "p"), scanName)
	require.ErrorIs(t, err, ErrInvalidQuery)
	scanErr := errors.New("读取失败")
	got, _, err := QueryRows(ctx, r, selectLabel(), func(rows *sql.Rows) (string, error) {
		s, err := scanName(rows)
		if s == "乙" {
			return "", scanErr
		}
		return s, err
	})
	require.ErrorIs(t, err, scanErr)
	require.Nil(t, got, "不得返回不完整结果")
	_, done, err = QueryRows(ctx, r, selectLabel(), func(*sql.Rows) (string, error) { panic("敏感信息") })
	<-done
	require.ErrorIs(t, err, errInternal)
	require.NotContains(t, err.Error(), "敏感信息")
	require.Zero(t, c.db.Stats().InUse)
	require.NoError(t, c.Close())
	_, done, err = QueryRows(ctx, r, selectLabel(), scanName)
	require.ErrorIs(t, err, ErrClosed)
	<-done
}

func TestQueryCompletionAfterCancel(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	db.results["c_label"] = fakeResult{cols: []string{"c_label"}, rows: [][]driver.Value{{"wait"}}}
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	t.Cleanup(finish)
	q := selectLabel()
	got, done, err := QueryRows(ctx, c, q, func(rows *sql.Rows) (string, error) {
		s, err := scanName(rows)
		cancel()
		<-release
		return s, err
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, got)
	select {
	case <-done:
		t.Fatal("尚未退出的 scan 不能提前完成")
	default:
	}
	// 调用方超时后立即修改构造器，在 race 检查下不应与异步读取冲突。
	q.Limit(10)
	finish()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("scan 退出时没有关闭通知")
	}
}

func TestProbeAndMetadata(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	db.results["SERVER_STATUS"] = fakeResult{cols: []string{"status"}, rows: [][]driver.Value{{1}}}
	db.results["ins_stables"] = fakeResult{cols: []string{"name"}, rows: [][]driver.Value{{"New-STB"}}}
	db.results["ins_columns"] = fakeResult{cols: []string{"name"}, rows: [][]driver.Value{{"ts"}, {"c_x"}}}
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	r := &Reader{queryEngine: c.queryEngine}
	ctx := t.Context()
	c.db.SetMaxOpenConns(1)
	held, err := c.db.Conn(ctx)
	require.NoError(t, err)
	require.NoError(t, r.ServerStatus(ctx))
	require.NoError(t, held.Close())
	db.results["SERVER_STATUS"] = fakeResult{cols: []string{"status"}, rows: [][]driver.Value{{0}}}
	require.ErrorIs(t, c.ServerStatus(ctx), ErrUnavailable)
	db.results["SERVER_STATUS"] = fakeResult{err: taosErr(0x129, "disk")}
	require.ErrorIs(t, r.ServerStatus(ctx), ErrUnavailable)
	c.probing.Store(true)
	require.ErrorIs(t, c.ServerStatus(ctx), ErrUnavailable)
	c.probing.Store(false)
	names, err := c.SuperTables(ctx, "iot_d30")
	require.NoError(t, err)
	require.Equal(t, []string{"New-STB"}, names)
	cols, err := r.SuperTableColumns(ctx, "iot_d30", "prop")
	require.NoError(t, err)
	require.Equal(t, []string{"ts", "c_x"}, cols)
	for _, q := range db.queries {
		require.True(t, strings.HasPrefix(q, "SELECT "), q)
	}
	_, err = c.SuperTables(ctx, "bad`")
	require.ErrorIs(t, err, ErrInvalidIdentifier)
	_, err = r.SuperTableColumns(ctx, "bad`", "ok")
	require.ErrorIs(t, err, ErrInvalidIdentifier)
	_, err = r.SuperTableColumns(ctx, "iot_d90", "bad'")
	require.ErrorIs(t, err, ErrInvalidIdentifier)
}

func TestDDLStopsWhenLeadershipEnds(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	db.results["DESCRIBE"] = eventDescribe()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db.execHook = func(string) error { cancel(); return nil }
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	_, err := c.AddColumns(ctx, "iot_d90", "event", []Column{{Name: "first_added", Type: TypeInt}, {Name: "not_added", Type: TypeBool}})
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, db.execLog(), 1)
	require.Contains(t, db.execLog()[0], "first_added")
}

func TestRawMetadataValidation(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	ctx := t.Context()
	for _, name := range []string{"", "\x00", strings.Repeat("x", MaxTableNameLen+1)} {
		_, _, err := c.DescribeSuperTableRaw(ctx, "iot_d90", name)
		require.ErrorIs(t, err, ErrInvalidIdentifier)
	}
	_, _, err := c.DescribeSuperTableRaw(ctx, "bad'", "event")
	require.ErrorIs(t, err, ErrInvalidIdentifier)
	db.results["DESCRIBE"] = fakeResult{
		cols: []string{"name", "type", "length", "note"},
		rows: [][]driver.Value{{"ts", "TIMESTAMP", 8, ""}, {"str", "NCHAR", 7, ""}, {"site", "NCHAR", 4, "TAG"}},
	}
	cols, tags, err := c.DescribeSuperTableRaw(ctx, "iot_d90", "Table`name")
	require.NoError(t, err)
	require.Equal(t, "DESCRIBE `iot_d90`.`Table``name`", db.queries[0])
	require.Equal(t, "NCHAR", cols[1].Type)
	require.Len(t, tags, 1)
	_, _, err = c.DescribeSuperTable(ctx, "iot_d90", "event")
	require.Error(t, err)
}

func TestQueryErrorClassification(t *testing.T) {
	t.Parallel()
	for code, want := range map[int32]error{
		0x2603: ErrTableNotFound, 0x0362: ErrTableNotFound, 0x061a: ErrTableNotFound,
		0x2602: ErrColumnNotFound, 0x0526: ErrColumnNotFound, 0x0388: ErrDatabaseNotFound,
	} {
		cause := taosErr(code, "missing")
		err := wrapQueryError("测试", cause)
		require.ErrorIs(t, err, want)
		require.ErrorIs(t, err, ErrSchemaMismatch)
		require.ErrorIs(t, err, cause)
		require.NotErrorIs(t, wrapDomain("写入", cause), want)
	}
	for _, code := range []int32{0x012e, 0x012b, 0x0129, 0x0613, 0x2208} {
		require.ErrorIs(t, wrapDomain("写入", taosErr(code, "disk")), ErrUnavailable)
	}
	require.ErrorIs(t, wrapQueryError("查询", driver.ErrBadConn), ErrUnavailable)
}
