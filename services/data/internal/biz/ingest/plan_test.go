package ingest

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type catalog struct {
	db                 route.Database
	dir                schema.Directory
	routeErr, modelErr error
	times              []time.Time
}

func (c *catalog) Select(_ context.Context, _ uuid.UUID, at time.Time) (route.Database, error) {
	c.times = append(c.times, at)
	return c.db, c.routeErr
}

func (c *catalog) ForWrite(_ context.Context, _ schema.Key, _ int64, ids []string) (schema.Directory, error) {
	for _, id := range ids {
		if _, ok := c.dir[id]; !ok {
			return nil, schema.ErrUnknownProperty
		}
	}
	return c.dir, c.modelErr
}

func fixture() (Planner, Message, *catalog) {
	c := &catalog{db: route.Database{Name: "iot_d30", KeepDays: 30}, dir: schema.Directory{
		"Temp":  {ID: "Temp", Columns: []schema.Field{{Name: "c_temp", Type: tsl.TypeDouble}}},
		"count": {ID: "count", Columns: []schema.Field{{Name: "c_count", Type: tsl.TypeInt}}},
		"flag":  {ID: "flag", Columns: []schema.Field{{Name: "c_flag", Type: tsl.TypeBool}}},
		"Sys:Data": {ID: "Sys:Data", Columns: []schema.Field{
			{Name: "c_sys__data__high", Field: "High", Type: tsl.TypeFloat},
			{Name: "c_sys__data__age", Field: "Age", Type: tsl.TypeInt},
			{Name: "c_sys__data__text", Field: "Text", Type: tsl.TypeText, Length: 4},
			{Name: "c_sys__data__flag", Field: "Flag", Type: tsl.TypeBool},
		}},
		"text":  {ID: "text", Ext: tsl.ExtText},
		"array": {ID: "array", Ext: tsl.ExtJSON},
	}}
	now := time.Unix(1800000000, 0).UTC()
	p := Planner{Clock: clock.NewFake(now), Routes: c, Schemas: c, Trace: route.Database{Name: "iot_trace", KeepDays: 15}}
	m := Message{
		Device: Device{TenantID: uuid.New(), ProductID: uuid.New(), DeviceID: uuid.New()},
		Mid:    idgen.NewV7At(now), Received: now, At: now.Add(-time.Hour), Version: 12,
	}
	return p, m, c
}

func TestReceptionBoundary(t *testing.T) {
	t.Parallel()
	p, m, _ := fixture()
	m.Source = &Source{Epoch: idgen.New(), Sequence: 1}
	m.Backfill = true
	cut := m.Received.Add(-28 * 24 * time.Hour)
	for _, offset := range []time.Duration{-time.Millisecond, 0, time.Millisecond} {
		m.Points = append(m.Points, Point{ID: "count", Time: cut.Add(offset), Value: int64(42), Eligible: new(false)})
	}
	for _, delay := range []time.Duration{0, 23 * time.Hour, 24 * time.Hour} {
		p.Clock = clock.NewFake(m.Received.Add(delay))
		rows, results := p.Prepare(t.Context(), []Message{m})
		require.Len(t, rows, 2, "处理延迟 %v，结果 %v", delay, results)
		require.Equal(t, 1, results[0].Discarded)
		require.Equal(t, cut, rows[0].At)
		require.Equal(t, cut.Add(time.Millisecond), rows[1].At)
	}
	p.Clock = clock.NewFake(m.Received.Add(24*time.Hour + time.Millisecond))
	rows, results := p.Prepare(t.Context(), []Message{m})
	require.Empty(t, rows)
	require.Equal(t, Expired, results[0].Outcome)
	require.Equal(t, 1, results[0].Discarded)
	m.Points = m.Points[:1]
	_, results = p.Prepare(t.Context(), []Message{m})
	require.Equal(t, len(m.Points), results[0].Discarded)
	require.Equal(t, Expired, results[0].Outcome)
}

func TestArchiveBoundary(t *testing.T) {
	t.Parallel()
	p, m, c := fixture()
	cut := m.Received.Add(-28 * 24 * time.Hour)
	for _, table := range []string{schema.Events, schema.JobLogs, schema.OtaLogs, schema.Status} {
		m.Stable = table
		m.At = cut.Add(-time.Millisecond)
		rows, results := p.Prepare(t.Context(), []Message{m})
		if table == schema.Status {
			require.Len(t, rows, 1)
			require.Zero(t, results[0].Discarded)
		} else {
			require.Empty(t, rows)
			require.Equal(t, Expired, results[0].Outcome)
			require.Equal(t, 1, results[0].Discarded)
		}
		m.At = cut
		rows, results = p.Prepare(t.Context(), []Message{m})
		require.Len(t, rows, 1)
		require.NoError(t, results[0].Err)
		require.Equal(t, m.Received, c.times[len(c.times)-1])
	}
	m.Stable = schema.DeviceLogs
	m.Lines = []Line{{Mid: m.Mid, At: cut.Add(-time.Millisecond)}, {Mid: idgen.New(), At: cut}}
	rows, _ := p.Prepare(t.Context(), []Message{m})
	require.Len(t, rows, 2)
	require.Equal(t, m.Received, rows[0].At)
	require.Equal(t, true, rows[0].Values["time_corrected"])
	require.Equal(t, cut, rows[1].At)
	m.Lines[1].Values = map[string]any{"content": strings.Repeat("Z", 4097)}
	rows, results := p.Prepare(t.Context(), []Message{m})
	require.Empty(t, rows)
	require.Equal(t, Invalid, results[0].Outcome)
}

func TestExtensionID(t *testing.T) {
	t.Parallel()
	src := uuid.MustParse("0190f3c2-5b7e-7cc2-a1f4-d5e6f7a8b9c0")
	for _, tc := range []struct{ id, want string }{
		{"Temp", "0190f3c2-5b7e-70d4-932f-03a8ce46e8f1"},
		{"Mod:Name", "0190f3c2-5b7e-7c49-a0c2-731a6cd3dbd2"},
		{"JSON", "0190f3c2-5b7e-77d3-9810-21b434ba0c04"},
	} {
		got := ExtensionID(src, tc.id)
		assert.Equal(t, tc.want, got.String())
		assert.Equal(t, uuid.Version(7), got.Version())
		assert.Equal(t, uuid.RFC4122, got.Variant())
		assert.Equal(t, src.Time(), got.Time())
	}
}

func TestPlanAndMerge(t *testing.T) {
	t.Parallel()
	p, first, c := fixture()
	x, y := first.At, first.At.Add(time.Second)
	first.Points = []Point{
		{ID: "count", Time: x, Value: int64(1)},
		{ID: "Temp", Time: x, Value: 2.5},
		{ID: "array", Time: x, Value: JSON("[ 1, 2 ]")},
		{ID: "text", Time: x, Value: "长文本"},
		{ID: "count", Time: y, Value: int64(8)},
		{ID: "count", Time: x.AddDate(-1, 0, 0), Value: int64(2)},
		{ID: "Sys:Data", Time: x, Value: JSON(`{"Flag":true,"Text":"abc","Age":7,"High":2.5}`)},
	}
	second := first
	second.Mid = idgen.New()
	second.Points = []Point{
		{ID: "count", Time: x.Add(time.Microsecond), Value: int64(9)}, {ID: "Sys:Data", Time: x, Value: JSON(`{"High":3.5}`)},
	}
	third := second
	third.Mid = idgen.New()
	third.Points = []Point{{ID: "flag", Time: x, Value: true}}
	other := third
	other.DeviceID = uuid.New()
	rows, out := p.Prepare(t.Context(), []Message{first, second, third, other})
	require.Len(t, rows, 7)
	require.Len(t, out, 4)
	for _, r := range out {
		assert.NoError(t, r.Err)
	}
	assert.Equal(t, first.Received, c.times[0])
	merged := Merge(rows)
	require.Len(t, merged, 5)
	assert.Equal(t, map[string]any{
		"c_count": int64(9), "c_flag": true, "c_temp": 2.5, "c_sys__data__flag": true,
		"c_sys__data__age": int64(7), "c_sys__data__high": 3.5, "c_sys__data__text": "abc",
	}, merged[0].Values)
	assert.Equal(t, int64(1), merged[0].Parts[0].Values["c_count"])
	assert.Len(t, merged[0].Parts, 3)
	assert.Equal(t, "[1,2]", merged[1].Values["value"])
	assert.Equal(t, ExtensionID(first.Mid, "array"), merged[1].Mid)
	assert.Equal(t, "长文本", merged[2].Values["value"])
	assert.Equal(t, y, merged[3].At)
	assert.Equal(t, other.DeviceID, merged[4].DeviceID)
	groups := Group(merged)
	require.Len(t, groups, 4)
	assert.Equal(t, []string{
		"ts", "c_count", "c_flag", "c_sys__data__age", "c_sys__data__flag",
		"c_sys__data__high", "c_sys__data__text", "c_temp",
	}, groups[0].Columns)
	assert.Len(t, groups[1].Rows, 2)
	assert.Equal(t, []string{"ts", "mid", "prop_id", "value"}, groups[1].Columns)
	assert.Equal(t, []string{"ts", "c_flag"}, groups[3].Columns)
}

func TestSplitGroups(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		payload   any
		n, groups int
	}{
		{"x", 2200, 3}, {make([]byte, 16384), 125, 3},
	} {
		rows := make([]Row, tc.n)
		for i := range rows {
			rows[i].Values = map[string]any{"a": tc.payload}
		}
		all := Group(rows)
		require.Len(t, all, tc.groups)
		n := 0
		for i := range all {
			g := &all[i]
			n += len(g.Rows)
			assert.LessOrEqual(t, len(g.Rows), maxRows)
			assert.Less(t, g.Bytes, maxBytes)
			assert.Equal(t, g.Bytes, g.sub(g.Rows).Bytes)
		}
		assert.Equal(t, tc.n, n)
	}
}

func TestInvalidProperty(t *testing.T) {
	t.Parallel()
	p, m, c := fixture()
	for _, tc := range []struct {
		id string
		v  any
	}{
		{"", 1},
		{"Temp", int64(3)},
		{"count", int64(math.MaxInt32) + 1},
		{"flag", "true"},
		{"Sys:Data", JSON("{}")},
		{"Sys:Data", JSON(`{"Age":"8"}`)},
		{"Sys:Data", JSON(`{"Age":null}`)},
		{"Sys:Data", JSON(`{"bad":3}`)},
		{"Sys:Data", JSON(`{"Text":"中文"}`)},
		{"Sys:Data", "{}"},
		{"array", JSON(`"a"`)},
		{"text", strings.Repeat("é", 8193)},
		{"text", JSON("[]")},
		{"Temp", math.NaN()},
		{"Temp", math.Inf(1)},
		{"temp", 2.5},
	} {
		m.Points = []Point{{ID: "count", Time: m.At, Value: int64(9)}, {ID: tc.id, Time: m.At, Value: tc.v}}
		rows, out := p.Prepare(t.Context(), []Message{m})
		assert.Empty(t, rows, tc.id)
		assert.Equal(t, Invalid, out[0].Outcome, tc.id)
	}
	r := schema.Field{Type: tsl.TypeLong}
	assert.True(t, scalar(r, int64(math.MaxInt64)))
	assert.False(t, scalar(schema.Field{Type: tsl.TypeFloat}, math.MaxFloat64))
	assert.False(t, scalar(schema.Field{Type: tsl.TypeArray}, JSON("[]")))
	_, err := fieldValue(schema.Field{Type: tsl.TypeStruct}, []byte("{}"))
	require.ErrorIs(t, err, ErrInvalid)
	m.Points = []Point{{ID: "count", Time: m.At, Value: int64(9)}}
	c.modelErr = schema.ErrStale
	rows, out := p.Prepare(t.Context(), []Message{m})
	assert.Empty(t, rows)
	assert.Equal(t, Retry, out[0].Outcome)
}

func TestFixedRows(t *testing.T) {
	t.Parallel()
	p, m, c := fixture()
	for _, tc := range []struct {
		stable, wantDB string
		at             time.Time
	}{
		{schema.Commands, "iot_d30", m.At},
		{schema.Events, "iot_d30", m.Received},
		{schema.Status, "iot_d30", m.Received},
		{schema.Messages, "iot_trace", time.Time{}},
		{schema.Connections, "iot_trace", time.Time{}},
	} {
		c.times = nil
		m.Stable = tc.stable
		m.Values = map[string]any{"revision": int64(1)}
		rows, results := p.Prepare(t.Context(), []Message{m})
		require.Len(t, rows, 1)
		assert.Equal(t, tc.wantDB, rows[0].Target.Database)
		assert.Equal(t, idgen.Compact(m.Mid), rows[0].Values["mid"])
		assert.Len(t, rows[0].Values, len(schema.Fixed(tc.stable))-1)
		assert.NoError(t, results[0].Err)
		if tc.at.IsZero() {
			assert.Empty(t, c.times)
		} else {
			assert.Equal(t, []time.Time{tc.at}, c.times)
		}
	}
	m.Stable = schema.Messages
	m.Simulated = true
	m.Values = map[string]any{"payload": make([]byte, 16384)}
	_, results := p.Prepare(t.Context(), []Message{m})
	require.NoError(t, results[0].Err)
	m.Values["payload"] = make([]byte, 16385)
	_, results = p.Prepare(t.Context(), []Message{m})
	require.ErrorIs(t, results[0].Err, ErrInvalid)
	assert.False(t, fits(int64(9), 10))
}

func TestPrepareDispositions(t *testing.T) {
	t.Parallel()
	p, m, c := fixture()
	for _, tc := range []struct {
		change func(*Message)
		want   Outcome
	}{
		{func(*Message) {}, Invalid},
		{func(a *Message) { a.Mid = uuid.Nil }, Invalid},
		{func(a *Message) { a.Invalid = ErrInvalid }, Invalid},
		{func(a *Message) { a.Simulated = true }, Skipped},
		{func(a *Message) { a.Stable = "unknown" }, Invalid},
		{func(a *Message) { a.Stable = schema.Commands; a.At = time.Time{} }, Invalid},
		{func(a *Message) { a.Stable = schema.Status; a.At = a.At.AddDate(-1, 0, 0) }, Expired},
		{func(a *Message) { a.Points = []Point{{ID: "Temp", Time: a.At.AddDate(-1, 0, 0), Value: 2.5}} }, Expired},
		{func(_ *Message) { c.routeErr = errors.New("route unavailable") }, Retry},
	} {
		cp := m
		tc.change(&cp)
		rows, results := p.Prepare(t.Context(), []Message{cp})
		require.Empty(t, rows)
		assert.Equal(t, tc.want, results[0].Outcome)
	}
	for i, want := range []string{"skipped", "expired", "written", "retry", "held", "invalid"} {
		assert.Equal(t, want, Outcome(i).String())
	}
}

func TestPrepareTagConflict(t *testing.T) {
	t.Parallel()
	p, m, _ := fixture()
	m.Points = []Point{{ID: "Temp", Value: 2.0, Time: m.At}}
	other, forged := m, m
	other.DeviceID = idgen.New()
	forged.TenantID = idgen.New()
	rows, results := p.Prepare(t.Context(), []Message{m, other, forged})
	require.Len(t, rows, 1)
	assert.Equal(t, other.DeviceID, rows[0].DeviceID)
	assert.Equal(t, Invalid, results[0].Outcome)
	assert.Equal(t, Invalid, results[2].Outcome)
	forged.Simulated = true
	rows, results = p.Prepare(t.Context(), []Message{m, other, forged})
	assert.Len(t, rows, 2)
	assert.Equal(t, Skipped, results[2].Outcome)
}

func TestPrepareMixedFixed(t *testing.T) {
	t.Parallel()
	p, m, _ := fixture()
	m.Stable = schema.Messages
	m.Values = map[string]any{"payload": []byte("a"), "topic": strings.Repeat("é", 128)}
	connection, tooLong, last := m, m, m
	connection.Stable = schema.Connections
	tooLong.Values = map[string]any{"payload": make([]byte, 16385)}
	last.Values = nil
	last.Mid = idgen.New()
	wide := m
	wide.Values = map[string]any{"topic": strings.Repeat("é", 129)}
	rows, results := p.Prepare(t.Context(), []Message{m, connection, tooLong, last, wide})
	require.ErrorIs(t, results[4].Err, ErrInvalid)
	require.ErrorIs(t, results[2].Err, ErrInvalid)
	require.Len(t, rows, 3)
	for i, index := range []int{0, 1, 3} {
		require.NoError(t, results[index].Err)
		require.Len(t, rows[i].Parts, 1)
		assert.Equal(t, index, rows[i].Parts[0].Index)
		assert.Equal(t, 1, cap(rows[i].Parts))
	}
	assert.Equal(t, []byte("a"), rows[0].Values["payload"])
	assert.NotContains(t, rows[1].Values, "payload")
	assert.Contains(t, rows[2].Values, "payload")
	assert.Nil(t, rows[2].Values["payload"])
	assert.Equal(t, idgen.Compact(last.Mid), rows[2].Values["mid"])
	assert.Equal(t, rows, Merge(rows))
	assert.Len(t, Group(rows), 2)
}
