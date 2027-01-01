//go:build integration

package tdengine

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/biz/trace"
)

type queryRoutes []route.Database

func (r queryRoutes) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return r, nil
}

func (f queryFixture) Directory(context.Context, uuid.UUID, uuid.UUID) (schema.Directory, error) {
	return f.dir, nil
}

func (f queryFixture) Lookup(_ context.Context, a query.Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	out := make(map[uuid.UUID]uuid.UUID)
	if a.TenantID == f.key.TenantID && a.Scope.DataScope == principal.ScopeAll {
		for _, id := range ids {
			if id != f.hidden {
				out[id] = f.key.ProductID
			}
		}
	}
	return out, nil
}

func (f queryFixture) service(t *testing.T) (*query.Service, query.Actor) {
	t.Helper()
	clk := clock.NewFake(f.now.Add(time.Hour))
	v := query.NewVisibility(f, time.Second, clk)
	t.Cleanup(v.Close)
	e := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: clk, Failures: 5}), nil)
	t.Cleanup(e.Close)
	return &query.Service{
		Clock: clk, Visibility: v, Catalog: f, Store: f.Queries, Executor: e, MaxBytes: 2 << 20,
		Routes:  queryRoutes{f.db, {Name: "iot_d90", KeepDays: 90}},
		TraceDB: route.Database{Name: schema.TraceDatabase, KeepDays: 15},
	}, query.Actor{TenantID: f.key.TenantID, Scope: query.Scope{DataScope: principal.ScopeAll}}
}

func (f queryFixture) logRows(t *testing.T, db, stable, prefix string, rows ...[]any) {
	t.Helper()
	fields := schema.Fixed(stable)
	cols := make([]string, 0, len(fields))
	for _, col := range fields {
		cols = append(cols, col.Name)
	}
	f.put(t, db, prefix, stable, stable, cols, rows...)
}

func traceMessage(ts time.Time, mid uuid.UUID, method, deviceID string, count int, simulated bool) []any {
	return []any{
		ts, idgen.Compact(mid), "/sys", method, deviceID, 200, "", 3,
		[]byte{0, 1, 255},
		count, 12,
		"node", "MQTT", 1, simulated, false, `{"truncated":true,"count":400,"items":["temp","arr"]}`, nil,
	}
}

func (f queryFixture) traceQueries(t *testing.T) {
	s, a := f.service(t)
	mid := idgen.NewV7At(f.now)
	child := idgen.Derive(mid, 1)
	expired := idgen.NewV7At(f.now.Add(-16 * 24 * time.Hour))
	simulation := idgen.NewV7At(f.now.Add(time.Second))
	early := f.now.Add(-3 * time.Hour)
	f.logRows(t, schema.TraceDatabase, schema.Messages, "msg",
		traceMessage(f.now, mid, "thing.event.property.post", "1", 2, false),
		traceMessage(f.now.Add(time.Second), simulation, "thing.event.property.post", "2", 1, true))
	f.logRows(t, f.db.Name, schema.Events, "ev",
		[]any{f.now, idgen.Compact(mid), "first", "info", `{}`, f.now, false, false},
		[]any{f.now.Add(-16 * 24 * time.Hour), idgen.Compact(expired), "old", "alert", `{}`, f.now, false, false})
	f.logRows(t, "iot_d90", schema.Events, "ev",
		[]any{early, idgen.Compact(child), "second", "alert", `{"temp":8}`, f.now, true, true})
	for _, id := range []uuid.UUID{mid, child} {
		got, err := trace.Get(t.Context(), s, a, id)
		require.NoError(t, err)
		require.Equal(t, f.device, got.DeviceID)
		require.Len(t, got.Messages, 1)
		m := got.Messages[0].Message
		require.Equal(t, []byte{0, 1, 255}, m.Payload)
		require.Equal(t, 12*time.Millisecond, m.Latency)
		require.Equal(t, []string{"temp", "arr"}, m.Dropped)
		require.EqualValues(t, 400, m.DroppedCount)
		require.Len(t, got.Events, 2)
		require.Equal(t, mid, got.Events[0].MID)
		require.Equal(t, child, got.Events[1].MID)
		require.Equal(t, early, got.Events[1].TS)
		require.True(t, got.Events[1].Event.Backfill)
	}
	old, err := trace.Get(t.Context(), s, a, expired)
	require.NoError(t, err)
	require.Len(t, old.Events, 1)
	require.Empty(t, old.Messages)
	sim, err := trace.Get(t.Context(), s, a, simulation)
	require.NoError(t, err)
	require.Empty(t, sim.Events)
	require.True(t, sim.Messages[0].Message.Simulated)
	f.traceVisibility(t, s, a, mid)
	r := query.LogRequest{
		Actor: a, DeviceID: f.device, Filter: query.Filter{Kind: query.EventLog, Level: "alert", EventID: "second"},
		Page: query.Page{Range: query.Range{Start: early, End: f.now.Add(time.Minute)}, Limit: 1},
	}
	rows, more, err := s.Logs(t.Context(), r)
	require.NoError(t, err)
	require.False(t, more)
	require.Len(t, rows, 1)
	require.Equal(t, child, rows[0].MID)
}

func (f queryFixture) traceVisibility(t *testing.T, s *query.Service, a query.Actor, mid uuid.UUID) {
	t.Helper()
	foreign, revoked := a, a
	foreign.TenantID = idgen.New()
	revoked.Scope.DataScope = principal.ScopeSelf
	for _, actor := range []query.Actor{foreign, revoked} {
		_, err := trace.Get(t.Context(), s, actor, mid)
		require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
	}
}

// traceWithoutMessages 使用从未产生报文记录的设备，它在 msg_log 中没有子表。
func (f queryFixture) traceWithoutMessages(t *testing.T) {
	f.device = idgen.New()
	s, a := f.service(t)
	report, command := idgen.NewV7At(f.now), idgen.NewV7At(f.now)
	first, second := idgen.Derive(report, 1), idgen.Derive(report, 2)
	f.logRows(t, f.db.Name, schema.Events, "ev",
		[]any{f.now, idgen.Compact(first), "first", "info", `{}`, f.now, false, false},
		[]any{f.now, idgen.Compact(second), "second", "info", `{}`, f.now, false, false})
	f.logRows(t, f.db.Name, schema.Commands, "cmd",
		traceCommand(f.now, f.now.Add(time.Second), command, 4, "thing.service.set", command.String()))
	for _, id := range []uuid.UUID{first, second} {
		got, err := trace.Get(t.Context(), s, a, id)
		require.NoError(t, err)
		require.Equal(t, f.device, got.DeviceID)
		require.Empty(t, got.Messages)
		require.Len(t, got.Events, 1)
		require.Equal(t, id, got.Events[0].MID)
	}
	got, err := trace.Get(t.Context(), s, a, command)
	require.NoError(t, err)
	require.Empty(t, got.Messages)
	require.EqualValues(t, 200, got.Command.Command.ReplyCode)
	_, err = trace.Get(t.Context(), s, a, report)
	require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
	rows, more, err := s.Logs(t.Context(), query.LogRequest{
		Actor: a, DeviceID: f.device, Filter: query.Filter{Kind: query.MessageLog},
		Page: query.Page{Range: query.Range{Start: f.now.Add(-time.Hour), End: f.now.Add(time.Hour)}, Limit: 10},
	})
	require.NoError(t, err)
	require.False(t, more)
	require.Empty(t, rows)
}

func traceCommand(created, reply time.Time, mid uuid.UUID, rev int64, method, id string) []any {
	return []any{
		created, idgen.Compact(idgen.Derive(mid, uint32(rev))), rev, "SERVICE_INVOKE", "ASYNC", "SUCCEEDED", method, "/cmd", 1, id,
		"{}", "{}", 200, "ok", "", "user", 1, created, nil, reply, nil, reply,
		idgen.Compact(mid),
	}
}

func (f queryFixture) traceCommands(t *testing.T) {
	s, a := f.service(t)
	const method = "thing.service.set"
	for i, id := range []string{"9876", ""} {
		created := f.now.Add(time.Duration(i+1) * time.Minute)
		mid := idgen.NewV7At(created)
		if id == "" {
			id = mid.String()
		}
		replyTime := created.Add(20 * time.Second)
		reply := idgen.NewV7At(replyTime)
		active := idgen.NewV7At(replyTime)
		// 较早的修订后写入，不能影响按最新修订返回。
		f.logRows(t, f.db.Name, schema.Commands, "cmd", traceCommand(created, replyTime, mid, 3, method, id),
			traceCommand(created, replyTime, mid, 2, method, id))
		f.logRows(t, "iot_d90", schema.Commands, "cmd", traceCommand(created, replyTime, mid, 1, method, id))
		f.logRows(t, schema.TraceDatabase, schema.Messages, "msg",
			traceMessage(replyTime, reply, method, id, 0, false), traceMessage(replyTime, active, "thing.property.post", id, 0, false))
		for _, key := range []uuid.UUID{mid, reply} {
			got, err := trace.Get(t.Context(), s, a, key)
			require.NoError(t, err)
			require.NotNil(t, got.Command)
			require.EqualValues(t, 3, got.Command.Command.Revision)
			require.True(t, got.Command.Command.DeliverTime.IsZero())
			require.True(t, got.Command.Command.FinishTime.Equal(replyTime))
			require.Len(t, got.Messages, 1)
			require.Equal(t, reply, got.Messages[0].MID)
		}
		got, err := trace.Get(t.Context(), s, a, active)
		require.NoError(t, err)
		require.Nil(t, got.Command)
	}
	// 每个修订一行之前写入的行没有指令 ID，不能返回，也不能使报文的追踪失败。
	replied := idgen.NewV7At(f.now)
	legacy := traceCommand(f.now.Add(-time.Second), f.now, idgen.New(), 4, "thing.service.old", "77")
	legacy[len(legacy)-1] = nil
	f.logRows(t, f.db.Name, schema.Commands, "cmd", legacy)
	f.logRows(t, schema.TraceDatabase, schema.Messages, "msg", traceMessage(f.now, replied, "thing.service.old", "77", 0, false))
	got, err := trace.Get(t.Context(), s, a, replied)
	require.NoError(t, err)
	require.Nil(t, got.Command)
	require.Len(t, got.Messages, 1)
}

func (f queryFixture) traceConnections(t *testing.T) {
	s, a := f.service(t)
	mid := idgen.NewV7At(f.now)
	reject := idgen.NewV7At(f.now)
	row := func(id uuid.UUID, ts time.Time, kind string, code, count int) []any {
		return []any{ts, idgen.Compact(id), kind, 8, "node", "127.0.0.1", "MQTT", "5", code, "ok", "", count, "SECRET", 90, nil}
	}
	f.logRows(t, schema.TraceDatabase, schema.Connections, "conn", row(mid, f.now, "CONNECTED", 0, 1),
		row(reject, f.now.Add(-65*time.Second), "PUBLISH_REJECTED", 128, 23))
	f.logRows(t, "iot_d90", schema.Status, "st",
		[]any{f.now, idgen.Compact(mid), 8, "ONLINE", "ok", "node", "127.0.0.1", "MQTT"})
	got, err := trace.Get(t.Context(), s, a, mid)
	require.NoError(t, err)
	require.EqualValues(t, 8, got.Status.Status.Epoch)
	require.Equal(t, 90*time.Second, got.Connection.Connection.Keepalive)
	got, err = trace.Get(t.Context(), s, a, reject)
	require.NoError(t, err)
	require.Nil(t, got.Status)
	require.EqualValues(t, 23, got.Connection.Connection.OccurrenceCount)
	require.Equal(t, "PUBLISH_REJECTED", got.Connection.Connection.Kind)
}
