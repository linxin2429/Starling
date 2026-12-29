package trace

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

type journal struct {
	query.Store
	now                   time.Time
	svc                   *query.Service
	actor                 query.Actor
	device                uuid.UUID
	rows                  []query.Entry
	hidden                bool
	resolveErr, lookupErr error
	authorized            atomic.Bool
	unsafeReads           atomic.Int32
}

func newJournal(t *testing.T) *journal {
	t.Helper()
	f := &journal{
		now: time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC), device: idgen.New(),
		actor: query.Actor{TenantID: idgen.New(), Scope: query.Scope{DataScope: principal.ScopeAll}},
	}
	c := clock.NewFake(f.now.Add(time.Hour))
	e := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: c, Failures: 5}), nil)
	v := query.NewVisibility(f, time.Second, c)
	t.Cleanup(v.Close)
	t.Cleanup(e.Close)
	f.svc = &query.Service{Clock: c, Routes: f, Visibility: v, Store: f, Executor: e, TraceDB: route.Database{Name: "trace", KeepDays: 15}}
	return f
}

func (f *journal) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return []route.Database{{Name: "device", KeepDays: 30}}, nil
}

func (f *journal) Lookup(_ context.Context, a query.Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	if f.hidden || f.resolveErr != nil || a.TenantID != f.actor.TenantID || !slices.Equal(ids, []uuid.UUID{f.device}) {
		return nil, f.resolveErr
	}
	f.authorized.Store(true)
	return map[uuid.UUID]uuid.UUID{f.device: idgen.New()}, nil
}

func (f *journal) Logs(_ context.Context, r query.LogRead, _ query.Pending) ([]query.Entry, error) {
	if (!r.KeysOnly && (!f.authorized.Load() || r.DeviceID != f.device)) || r.TenantID != f.actor.TenantID {
		f.unsafeReads.Add(1)
		return nil, biz.ErrPermissionDenied
	}
	if f.lookupErr != nil {
		return nil, f.lookupErr
	}
	var out []query.Entry
	for i := range f.rows {
		e := f.rows[i]
		if e.Kind != r.Kind || e.TS.Before(r.Start) || !e.TS.Before(r.End) {
			continue
		}
		if len(r.MIDs) > 0 && !slices.Contains(r.MIDs, e.MID) || r.Prefix != uuid.Nil && !query.SamePrefix(r.Prefix, e.MID) {
			continue
		}
		if !matchReply(e, r.Filter) {
			continue
		}
		if r.KeysOnly {
			key := query.Entry{Kind: e.Kind, Cursor: e.Cursor, DeviceID: e.DeviceID}
			if e.Message != nil {
				key.Message = &query.Message{EventCount: e.Message.EventCount}
			}
			e = key
		}
		out = append(out, e)
	}
	sorted := query.MergeLogs([][]query.Entry{out}, r.Ascending)
	if !r.After.TS.IsZero() {
		i := slices.IndexFunc(sorted, func(e query.Entry) bool { return e.Cursor == r.After })
		if i < 0 {
			return nil, biz.ErrUnavailable
		}
		sorted = sorted[i+1:]
	}
	return sorted[:min(len(sorted), r.Limit)], nil
}

func matchReply(e query.Entry, f query.Filter) bool {
	var method, id string
	switch {
	case e.Command != nil:
		method, id = e.Command.Method, e.Command.MessageID
	case e.Message != nil:
		method, id = e.Message.Method, e.Message.MessageID
	}
	return (f.Method == "" || method == f.Method) && (f.MessageID == "" || id == f.MessageID)
}

func (f *journal) read(t *testing.T, mid uuid.UUID) Result {
	t.Helper()
	f.authorized.Store(false)
	got, err := Get(t.Context(), f.svc, f.actor, mid)
	require.NoError(t, err)
	require.Equal(t, f.device, got.DeviceID)
	require.Zero(t, f.unsafeReads.Load())
	return got
}

func TestMessageAndDerivedEvents(t *testing.T) {
	f := newJournal(t)
	src := idgen.NewV7At(f.now)
	child := idgen.Derive(src, 1)
	late := idgen.Derive(src, 256)
	f.rows = []query.Entry{
		{Kind: query.MessageLog, DeviceID: f.device, Cursor: query.Cursor{MID: src, TS: f.now}, Message: &query.Message{EventCount: 257}},
		{Kind: query.EventLog, DeviceID: f.device, Cursor: query.Cursor{MID: src, TS: f.now}, Event: &query.Event{ReceiveTime: f.now}},
		{Kind: query.EventLog, DeviceID: f.device, Cursor: query.Cursor{MID: child, TS: f.now}, Event: &query.Event{ReceiveTime: f.now}},
		{Kind: query.EventLog, DeviceID: f.device, Cursor: query.Cursor{MID: late, TS: f.now.Add(-8 * time.Hour)}, Event: &query.Event{ReceiveTime: f.now}},
	}
	// 反查命中相同毫秒前缀的第 257 条报文，覆盖复合键再次取数。
	for i := range 256 {
		f.rows = append(f.rows, query.Entry{
			Kind: query.MessageLog, DeviceID: f.device,
			Cursor:  query.Cursor{MID: idgen.NewV7At(f.now), TS: f.now.Add(time.Duration(i+1) * time.Millisecond)},
			Message: &query.Message{EventCount: 1},
		})
	}
	for _, mid := range []uuid.UUID{src, child, late} {
		got := f.read(t, mid)
		require.Len(t, got.Events, 3)
		require.Equal(t, late, got.Events[2].MID)
		require.Equal(t, src, got.Messages[0].MID)
	}
	f.rows[0].Message.Simulated = true
	require.Empty(t, f.read(t, src).Events)
	f.rows = f.rows[1:4]
	require.Empty(t, f.read(t, child).Messages)
	_, err := Get(t.Context(), f.svc, f.actor, late)
	require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
}

// 成功报文默认没有处理记录，事件与指令只能返回自身的流水，其余 mid 按不存在处理。
func TestTraceWithoutMessageLog(t *testing.T) {
	f := newJournal(t)
	// 一条 batch/post 依次产出一条属性与两条事件。属性行不带 mid，因此报文自身的 mid 没有任何流水。
	report := idgen.NewV7At(f.now)
	first, second := idgen.Derive(report, 1), idgen.Derive(report, 2)
	command, reply := idgen.NewV7At(f.now), idgen.NewV7At(f.now.Add(time.Second))
	event := func(mid uuid.UUID) query.Entry {
		return query.Entry{
			Kind: query.EventLog, DeviceID: f.device, Cursor: query.Cursor{MID: mid, TS: f.now},
			Event: &query.Event{ReceiveTime: f.now},
		}
	}
	f.rows = []query.Entry{
		event(first), event(second),
		{
			Kind: query.CommandLog, DeviceID: f.device, Cursor: query.Cursor{MID: command, TS: f.now},
			Command: &query.Command{Method: "thing.service.ring", MessageID: command.String(), ReplyCode: 200, Output: `{"n":1}`},
		},
		// 同一毫秒收到的部分丢弃报文有记录，但上面的事件不是由它产出的。
		{
			Kind: query.MessageLog, DeviceID: f.device, Cursor: query.Cursor{MID: idgen.NewV7At(f.now), TS: f.now},
			Message: &query.Message{Method: "thing.batch.post", EventCount: 3, Dropped: []string{"v1"}},
		},
	}
	for _, mid := range []uuid.UUID{first, second} {
		require.Equal(t, Result{DeviceID: f.device, Events: []query.Entry{event(mid)}}, f.read(t, mid))
	}
	require.Equal(t, Result{DeviceID: f.device, Command: &f.rows[2]}, f.read(t, command))
	for _, mid := range []uuid.UUID{report, reply} {
		_, err := Get(t.Context(), f.svc, f.actor, mid)
		require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
	}
	require.Zero(t, f.unsafeReads.Load())
}

func TestCommandTraceMatchesMethodAndTime(t *testing.T) {
	for _, numeric := range []bool{true, false} {
		f := newJournal(t)
		mid := idgen.NewV7At(f.now)
		id := mid.String()
		if numeric {
			id = "2301"
		}
		const method = "thing.service.ring"
		f.rows = []query.Entry{
			{Kind: query.CommandLog, DeviceID: f.device, Cursor: query.Cursor{MID: mid, TS: f.now}, Command: &query.Command{Method: method, MessageID: id}},
		}
		add := func(at time.Time, op, ref string) uuid.UUID {
			key := idgen.NewV7At(at)
			f.rows = append(f.rows, query.Entry{
				Kind: query.MessageLog, DeviceID: f.device, Cursor: query.Cursor{MID: key, TS: at},
				Message: &query.Message{Method: op, MessageID: ref},
			})
			return key
		}
		start := f.now.Add(time.Minute)
		active := add(start, "thing.property.post", id)
		reply := add(start.Add(time.Second), method, id)
		foreign := add(start.Add(2*time.Second), method, "not-an-id")
		for i := range 14 {
			add(start.Add(time.Duration(i+3)*time.Second), method, id)
		}
		require.Nil(t, f.read(t, active).Command)
		require.Nil(t, f.read(t, foreign).Command)
		require.Equal(t, mid, f.read(t, reply).Command.MID)
		got := f.read(t, mid)
		require.Len(t, got.Messages, 10)
		require.Equal(t, reply, got.Messages[0].MID)
		if numeric {
			f.svc.Clock = clock.NewFake(f.now.Add(9 * 24 * time.Hour))
			late := add(f.now.Add(8*24*time.Hour), method, id)
			require.Nil(t, f.read(t, late).Command)
		}
	}
}

func TestStatusTraceWindowAndVisibility(t *testing.T) {
	f := newJournal(t)
	mid := idgen.NewV7At(f.now)
	f.rows = []query.Entry{
		{Kind: query.StatusLog, DeviceID: f.device, Cursor: query.Cursor{MID: mid, TS: f.now}, Status: &query.Status{Epoch: 7}},
		{Kind: query.ConnectionLog, DeviceID: f.device, Cursor: query.Cursor{MID: mid, TS: f.now.Add(-67 * time.Second)}, Connection: &query.Connection{Epoch: 7}},
	}
	out := f.read(t, mid)
	require.EqualValues(t, 7, out.Status.Status.Epoch)
	require.EqualValues(t, 7, out.Connection.Connection.Epoch)
	f.rows[0].TS = f.now.Add(-time.Minute)
	require.NotNil(t, f.read(t, mid).Status)
	f.hidden = true
	f.authorized.Store(false)
	_, hidden := Get(t.Context(), f.svc, f.actor, mid)
	require.ErrorIs(t, hidden, biz.ErrMessageTraceNotFound)
	f.hidden = false
	f.resolveErr = biz.ErrUnavailable
	_, err := Get(t.Context(), f.svc, f.actor, mid)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.rows = nil
	_, absent := Get(t.Context(), f.svc, f.actor, mid)
	require.Equal(t, errorx.From(hidden).Metadata(), errorx.From(absent).Metadata())
	require.ErrorIs(t, absent, biz.ErrMessageTraceNotFound)
	f.lookupErr = biz.ErrTimeout
	_, err = Get(t.Context(), f.svc, f.actor, mid)
	require.ErrorIs(t, err, biz.ErrTimeout)
	_, err = Get(t.Context(), f.svc, f.actor, uuid.Nil)
	require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
	require.Zero(t, f.unsafeReads.Load())
}
