//go:build integration

package tdengine

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/biz/trace"
)

// 在旧表写入数据，再追加网关列。升级前的行必须仍可读，新旧行可以同时查询。
func (f queryFixture) upgradeTraces(t *testing.T, tables Tables) {
	t.Helper()
	f.device = idgen.New()
	s, a := f.service(t)
	gateway := idgen.New()
	for _, kind := range []query.Kind{query.MessageLog, query.ConnectionLog} {
		table, prefix := logTable(kind)
		cols := schema.Fixed(table)
		last := len(cols) - 1
		require.Equal(t, "gateway_id", cols[last].Name)
		target := schema.Target{Database: schema.TraceDatabase, Stable: table}
		require.NoError(t, tables.Ensure(t.Context(), schema.Plan{Target: target, Columns: cols[:last]}))
		names := make([]string, last)
		for i, c := range cols[:last] {
			names[i] = c.Name
		}
		row := traceMessage(f.now, idgen.New(), "post", "1", 0, false)
		if kind == query.ConnectionLog {
			row = []any{
				f.now, idgen.Compact(idgen.New()), "connected", 1, "node", "addr", "MQTT", "5",
				0, "", "", 1, "SECRET", 30, nil,
			}
		}
		prefix = prefix[:len(prefix)-1]
		f.put(t, target.Database, prefix, table, table, names, row[:last])
		require.NoError(t, tables.Ensure(t.Context(), schema.Plan{Target: target, Columns: cols}))
		row[0], row[1], row[last] = f.now.Add(time.Second), idgen.Compact(idgen.New()), idgen.Compact(gateway)
		f.logRows(t, target.Database, table, prefix, row)
		rows, more, err := s.Logs(t.Context(), query.LogRequest{
			Actor: a, DeviceID: f.device, Filter: query.Filter{Kind: kind}, Limit: 10, Ascending: true,
			Start: f.now, End: f.now.Add(time.Minute),
		})
		require.NoError(t, err)
		require.False(t, more)
		require.Len(t, rows, 2)
		if kind == query.ConnectionLog {
			require.Empty(t, rows[0].Connection.GatewayID)
			require.Equal(t, gateway, rows[1].Connection.GatewayID)
		} else {
			require.Empty(t, rows[0].Message.GatewayID)
			require.Equal(t, gateway, rows[1].Message.GatewayID)
		}
	}
}

func (f queryFixture) deviceArchives(t *testing.T) {
	s, a := f.service(t)
	now := f.now
	read := func(filter query.Filter) []query.Entry {
		t.Helper()
		rows, more, err := s.Logs(t.Context(), query.LogRequest{
			Actor: a, DeviceID: f.device, Filter: filter, Limit: 20, Ascending: true,
			Start: now, End: now.Add(time.Minute),
		})
		require.NoError(t, err)
		require.False(t, more)
		return rows
	}
	id := idgen.New()
	first, second := idgen.Compact(id), idgen.Compact(idgen.New())
	job := idgen.New()
	db := f.db.Name
	f.logRows(t, db, schema.DeviceLogs, "dlog",
		[]any{now, first, "info", nil, nil, nil, "打开空调", now, false},
		[]any{now.Add(time.Second), second, "error", "m'1", "E1", "trace", "过热", now, true})
	rows := read(query.Filter{Kind: query.DeviceLog, Module: "m'1", Code: "E1", Level: "error"})
	require.Len(t, rows, 1)
	require.Equal(t, "过热", rows[0].Log.Content)
	require.True(t, rows[0].Log.Corrected)
	require.Empty(t, read(query.Filter{Kind: query.DeviceLog, Code: "other"}))
	require.Empty(t, read(query.Filter{Kind: query.DeviceLog})[0].Log.Module)

	f.logRows(t, db, schema.JobLogs, "job",
		[]any{now, first, idgen.Compact(job), second, 1, "message", "failed", 0, "FAILED", nil, now, nil},
		[]any{now.Add(time.Second), second, first, second, 2, "service_invoke", "succeeded", nil, nil, first, now, now})
	rows = read(query.Filter{Kind: query.JobLog, JobID: job})
	require.Len(t, rows, 1)
	require.Equal(t, new(int32(0)), rows[0].Job.Progress)
	require.True(t, rows[0].Job.Started.IsZero())
	rows = read(query.Filter{Kind: query.JobLog})
	require.Len(t, rows, 2)
	require.Nil(t, rows[1].Job.Progress)
	require.Equal(t, id, rows[1].Job.CommandMID)
	require.True(t, now.Equal(rows[1].Job.Started))

	f.logRows(t, db, schema.OtaLogs, "ota",
		[]any{now, first, int64(11), "version_changed", "default", nil, "1", nil, nil, nil, nil, nil, nil},
		[]any{
			now.Add(time.Second), second, int64(12), "upgrade_finished", "motor", "1", "1", "2",
			idgen.Compact(job), first, 3, "failed", "ERR",
		})
	rows = read(query.Filter{Kind: query.OTALog, Module: "motor"})
	require.Len(t, rows, 1)
	require.Equal(t, job, rows[0].OTA.JobID)
	require.Equal(t, new(int32(3)), rows[0].OTA.Attempt)
	rows = read(query.Filter{Kind: query.OTALog})
	require.Len(t, rows, 2)
	require.Nil(t, rows[0].OTA.Attempt)
	require.Empty(t, rows[0].OTA.JobID)
	f.sameTimePages(t)
}

// 游标所在毫秒有多行，且探测下一个时间戳时没有结果，仍须返回同毫秒余下的记录。
func (f queryFixture) sameTimePages(t *testing.T) {
	t.Helper()
	s, a := f.service(t)
	at := f.now.Add(2 * time.Minute)
	ids := make([]string, 9)
	entries := make([][]any, len(ids))
	for i := range entries {
		ids[i] = idgen.Compact(idgen.New())
		entries[i] = []any{at, ids[i], "info", "motor", nil, nil, "日志", at, false}
	}
	f.logRows(t, f.db.Name, schema.DeviceLogs, "dlog", entries...)
	slices.Sort(ids)
	for _, asc := range []bool{true, false} {
		req := query.LogRequest{
			Actor: a, DeviceID: f.device, Filter: query.Filter{Kind: query.DeviceLog, Module: "motor"},
			Page: query.Page{Range: query.Range{Start: at, End: at.Add(time.Second)}, Limit: 4, Ascending: asc},
		}
		var got []string
		for page := range 3 {
			rows, more, err := s.Logs(t.Context(), req)
			require.NoError(t, err)
			require.Equal(t, page < 2, more)
			require.NotEmpty(t, rows)
			for i := range rows {
				got = append(got, idgen.Compact(rows[i].MID))
			}
			req.After = rows[len(rows)-1].Cursor
		}
		require.Equal(t, ids, got)
		slices.Reverse(ids)
	}
}

func (f queryFixture) gatewayTrace(t *testing.T) {
	now := f.now.Add(10 * time.Minute)
	src := idgen.NewV7At(now)
	child := idgen.Derive(src, 1)
	f.logRows(t, schema.TraceDatabase, schema.Messages, "msg", traceMessage(now, src, "thing.pack.post", "1", 3, false))
	sub := f
	sub.device = idgen.New()
	sub.logRows(t, f.db.Name, schema.Events, "ev",
		[]any{now.Add(-120 * time.Second), idgen.Compact(src), "change", "info", "{}", now, false, false},
		[]any{now.Add(-time.Minute), idgen.Compact(child), "change", "info", "{}", now, false, false})
	hidden := f
	hidden.device = idgen.New()
	other := idgen.Derive(src, 2)
	hidden.logRows(t, f.db.Name, schema.Events, "ev",
		[]any{now.Add(5 * time.Minute), idgen.Compact(other), "private", "info", "{}", now, false, false})
	f.hidden = hidden.device
	s, a := f.service(t)
	for _, mid := range []string{src.String(), child.String()} {
		id, err := idgen.Parse(mid)
		require.NoError(t, err)
		result, err := trace.Get(t.Context(), s, a, id)
		require.NoError(t, err)
		require.Len(t, result.Messages, 1)
		require.Len(t, result.Events, 2)
		require.Equal(t, int32(3), result.Messages[0].Message.EventCount)
		require.Equal(t, src, result.Events[0].MID)
		require.Equal(t, child, result.Events[1].MID)
		for i := range result.Events {
			require.Equal(t, sub.device, result.Events[i].DeviceID)
		}
		require.Equal(t, src, result.Messages[0].MID)
	}
	// 最后一个事件在报文的打包窗口内、常规定位窗口外。反推到可见报文也不能暴露隐藏的目标。
	_, err := trace.Get(t.Context(), s, a, other)
	require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
	f.hidden = sub.device
	s, a = f.service(t)
	result, err := trace.Get(t.Context(), s, a, src)
	require.NoError(t, err)
	require.Len(t, result.Events, 1)
	require.Equal(t, other, result.Events[0].MID)
	result, err = trace.Get(t.Context(), s, a, other)
	require.NoError(t, err)
	require.Len(t, result.Events, 1)
	require.Equal(t, other, result.Events[0].MID)
	_, err = trace.Get(t.Context(), s, a, child)
	require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
	f.hidden = f.device
	s, a = f.service(t)
	for _, mid := range []string{src.String(), child.String()} {
		id, err := idgen.Parse(mid)
		require.NoError(t, err)
		result, err = trace.Get(t.Context(), s, a, id)
		require.NoError(t, err)
		require.Empty(t, result.Messages)
		require.Len(t, result.Events, 1)
		require.Equal(t, sub.device, result.DeviceID)
	}
	f.historyTrace(t, sub, now.Add(time.Minute))
}

func (f queryFixture) historyTrace(t *testing.T, sub queryFixture, now time.Time) {
	f.hidden = idgen.New()
	s, a := f.service(t)
	src := idgen.NewV7At(now)
	late, recent := idgen.Derive(src, 1), idgen.Derive(src, 2)
	f.logRows(t, schema.TraceDatabase, schema.Messages, "msg", traceMessage(now, src, "thing.history.post", "2", 3, false))
	f.logRows(t, f.db.Name, schema.Events, "ev",
		[]any{now.Add(-time.Hour), idgen.Compact(src), "gateway", "info", "{}", now, true, false})
	sub.logRows(t, f.db.Name, schema.Events, "ev",
		[]any{now.Add(-time.Hour), idgen.Compact(late), "old", "info", "{}", now, true, false},
		[]any{now.Add(-time.Second), idgen.Compact(recent), "recent", "info", "{}", now, true, false})
	result, err := trace.Get(t.Context(), s, a, src)
	require.NoError(t, err)
	require.Len(t, result.Events, 1)
	require.Equal(t, "gateway", result.Events[0].Event.ID)
	result, err = trace.Get(t.Context(), s, a, recent)
	require.NoError(t, err)
	require.Len(t, result.Events, 1)
	require.Equal(t, "recent", result.Events[0].Event.ID)
	require.Len(t, result.Messages, 1)
	result, err = trace.Get(t.Context(), s, a, late)
	require.NoError(t, err)
	require.Len(t, result.Messages, 1)
	require.Empty(t, result.Events)
	f.hidden = f.device
	s, a = f.service(t)
	_, err = trace.Get(t.Context(), s, a, late)
	require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
}
