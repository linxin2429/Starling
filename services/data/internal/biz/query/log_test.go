package query

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

func TestLogsMerge(t *testing.T) {
	f := sampleData(t)
	now := f.now.Add(-time.Minute)
	first := Entry{Kind: EventLog, Cursor: Cursor{TS: now, MID: uuid.UUID{15: 1}}, Event: &Event{ID: "old"}}
	second := Entry{Kind: EventLog, Cursor: Cursor{TS: now, MID: uuid.UUID{15: 2}}}
	third := Entry{Kind: EventLog, Cursor: Cursor{TS: now.Add(time.Second), MID: uuid.UUID{15: 3}}}
	fresh := first
	fresh.Event = &Event{ID: "new"}
	f.logs = map[string][]Entry{"old": {first, second}, "new": {fresh, third}, "trace": {}}
	r := LogRequest{Actor: f.actor, DeviceID: f.device, Filter: Filter{Kind: EventLog}, Page: Page{Range: Range{Start: now, End: f.now}, Limit: 2}}
	got, more, err := f.svc.Logs(t.Context(), r)
	require.NoError(t, err)
	require.True(t, more)
	require.Equal(t, []Entry{third, second}, got)
	r.Ascending = true
	got, more, err = f.svc.Logs(t.Context(), r)
	require.NoError(t, err)
	require.True(t, more)
	require.Equal(t, []Entry{fresh, second}, got)
	r.Kind = MessageLog
	r.Start = now.Add(-15 * 24 * time.Hour)
	_, _, err = f.svc.Logs(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrQueryRangeExceeded)
	r.Kind = EventLog
	f.errorTD = biz.ErrTimeout
	_, _, err = f.svc.Logs(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrTimeout)
	f.dbs = nil
	_, _, err = f.svc.Logs(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	r.DeviceID = idgen.New()
	_, _, err = f.svc.Logs(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
}

func TestReadLogsOnlyLocators(t *testing.T) {
	f := sampleData(t)
	tenant := f.actor.TenantID
	for _, read := range []LogRead{
		{TenantID: idgen.New(), DeviceID: f.device},
		{TenantID: tenant, Filter: Filter{KeysOnly: true}},
		{TenantID: tenant, Filter: Filter{MIDs: []uuid.UUID{idgen.New()}}},
		{TenantID: tenant, Filter: Filter{Kind: DeviceLog, KeysOnly: true, Prefix: idgen.New()}},
		{TenantID: tenant, Filter: Filter{Kind: JobLog, KeysOnly: true, MIDs: []uuid.UUID{idgen.New()}}},
		{TenantID: tenant, Filter: Filter{Kind: OTALog, KeysOnly: true, MIDs: []uuid.UUID{idgen.New()}}},
	} {
		_, err := f.svc.ReadLogs(t.Context(), tenant, []LogRead{read})
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
	}
	require.Zero(t, f.queries.Load())
	old := Entry{Kind: CommandLog, Cursor: Cursor{TS: f.now, MID: idgen.New()}, Command: &Command{Revision: 10}}
	other := old
	other.Command = &Command{Revision: 9}
	got := MergeLogs([][]Entry{{old}, {other}}, false)
	require.Equal(t, []Entry{old}, got)
	require.True(t, SamePrefix(old.MID, idgen.Derive(old.MID, 1)))
	require.False(t, SamePrefix(old.MID, uuid.Nil))
}

func TestVisibleEvents(t *testing.T) {
	f := sampleData(t)
	f.devices[idgen.New()] = f.pid // 合并查找时还可能返回其他请求的设备。
	keys := []Entry{
		{DeviceID: f.device, Cursor: Cursor{MID: idgen.New()}},
		{DeviceID: idgen.New(), Cursor: Cursor{MID: idgen.New()}},
		{DeviceID: f.device, Cursor: Cursor{MID: idgen.New()}},
	}
	v := f.svc.Visibility
	got, err := v.VisibleEvents(t.Context(), f.actor, keys)
	require.NoError(t, err)
	require.Equal(t, Filter{
		Kind: EventLog, visible: []uuid.UUID{f.device}, MIDs: []uuid.UUID{keys[0].MID, keys[2].MID},
	}, got)
	require.True(t, LogRead{Filter: got}.Scoped())

	other := Actor{TenantID: idgen.New(), Scope: f.actor.Scope}
	got, err = v.VisibleEvents(t.Context(), other, keys)
	require.NoError(t, err)
	require.Equal(t, Filter{Kind: EventLog}, got)
	require.False(t, LogRead{Filter: got}.Scoped())
	got, err = v.VisibleEvents(t.Context(), f.actor, nil)
	require.NoError(t, err)
	require.False(t, LogRead{Filter: got}.Scoped())
	_, err = v.VisibleEvents(t.Context(), Actor{}, keys)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
}
