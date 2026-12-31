package biz

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func coldRoom() Definition {
	return Definition{
		DisplayName: "冷柜", Level: 3, Spec: Spec{
			Kind: Threshold, ProductID: idgen.NewString(), ModelVersion: 1, Identifier: "temp", Unit: "℃",
			Parameters: Parameters{
				Threshold: new(8.0), ClearThreshold: new(5.0), RaiseAfter: new(300 * time.Second),
				ClearAfter: new(time.Minute), MaxGap: new(90 * time.Second), Lateness: new(time.Duration(0)),
			},
		}, Overridable: []string{"threshold", "clear_threshold"},
	}
}

func TestColdRoomTemplate(t *testing.T) {
	base := coldRoom()
	require.NoError(t, (Resource{Kind: Template, Definition: base}).ValidateDraft(500))
	deviceA, deviceB := idgen.NewString(), idgen.NewString()
	r := Resource{Kind: Policy, Definition: Definition{
		DisplayName: "仓库", TemplateID: idgen.NewString(), TemplateRevision: 1, Level: 4,
		Spec: Spec{
			DeviceIDs: []string{deviceA, deviceB},
			Overrides: []Override{{deviceB, &Parameters{Threshold: new(6.0), ClearThreshold: new(4.0)}}},
		},
	}}
	require.NoError(t, r.ValidateDraft(500))
	d, err := r.Effective(&base)
	require.NoError(t, err)
	require.Equal(t, base.Spec.Parameters, d.Spec.Parameters)
	require.Equal(t, 6.0, *d.Spec.Overrides[0].Parameters.Threshold)
	encoded, err := Snapshot(d)
	require.NoError(t, err)
	var restored Definition
	require.NoError(t, Restore(encoded, &restored))
	require.Equal(t, d.Spec.Parameters, restored.Spec.Parameters)
	require.Equal(t, d.Spec.Overrides, restored.Spec.Overrides)
	require.ElementsMatch(t, []string{
		"alarm:alarmPolicy:publish", "device:device:read", "product:thingModel:read", "data:property:read",
	}, d.Permissions())
	r.Spec.Overrides[0].Parameters.ClearAfter = new(time.Second)
	_, err = r.Effective(&base)
	require.ErrorIs(t, err, ErrOverride)
	r.Spec.Overrides[0].Parameters = &Parameters{Threshold: new(3.0)}
	_, err = r.Effective(&base)
	require.ErrorIs(t, err, ErrOverride)
	o, err := MergeOverrides(r.Spec.Overrides, []Override{{deviceB, nil}}, 500)
	require.NoError(t, err)
	require.Empty(t, o)
}

func TestDraftValidation(t *testing.T) {
	for _, tc := range []struct {
		field  string
		modify func(*Resource)
	}{
		{"name", func(r *Resource) { r.DisplayName = "  " }},
		{"level", func(r *Resource) { r.Level = 6 }},
		{"missing spec", func(r *Resource) { r.Spec.Kind = 0 }},
		{"template", func(r *Resource) { r.TemplateRevision = 1 }},
		{"clear route", func(r *Resource) { r.NotifyClear = true }},
		{"empty route", func(r *Resource) { r.Route.ID = idgen.NewString() }},
		{"invalid suppression", func(r *Resource) { r.Inhibition = &Inhibition{} }},
		{"escalation", func(r *Resource) { r.Escalations = []Escalation{{Offset: time.Minute}} }},
		{"timeout", func(r *Resource) { r.Storm = &Storm{Window: time.Second, Threshold: 3} }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			r := Resource{Kind: Policy, Definition: coldRoom()}
			tc.modify(&r)
			require.Error(t, r.ValidateDraft(500))
		})
	}
	base := coldRoom()
	base.Spec.Parameters.Threshold = new(math.NaN())
	require.Error(t, base.Spec.validate())
	template := Resource{Kind: Template, Definition: coldRoom()}
	template.Spec.DeviceIDs = []string{idgen.NewString()}
	require.Error(t, template.ValidateDraft(500))
	template.Spec.DeviceIDs = nil
	template.Overridable = []string{"name"}
	require.Error(t, template.ValidateDraft(500))
	require.Error(t, (Resource{Definition: coldRoom()}).ValidateDraft(500))
}

func TestKinds(t *testing.T) {
	pid, dev := idgen.NewString(), idgen.NewString()
	for _, test := range []struct {
		name  string
		spec  Spec
		valid bool
	}{
		{"event", Spec{Kind: Event, ProductID: pid, ModelVersion: 1, Identifier: "door", ClearEvent: "closed"}, true},
		{"same event", Spec{Kind: Event, ProductID: pid, ModelVersion: 1, Identifier: "door", ClearEvent: "door"}, false},
		{"offline", Spec{Kind: Offline, ProductID: pid, Parameters: Parameters{RaiseAfter: new(time.Minute)}}, true},
		{"missing", Spec{
			Kind: Missing, ProductID: pid, ModelVersion: 2, Identifier: "temp",
			Parameters: Parameters{RaiseAfter: new(time.Hour)},
		}, true},
		{"scene", Spec{Kind: Scene, ProductID: pid, DeviceIDs: []string{dev}, Signals: []SignalKind{Raise, Clear}}, true},
		{"scene no targets", Spec{Kind: Scene, ProductID: pid, Signals: []SignalKind{Raise}}, false},
		{"ambiguous", Spec{Kind: Scene, ProductID: pid, DeviceIDs: []string{dev}, GroupID: dev, Signals: []SignalKind{Raise}}, false},
		{"window", Spec{
			Kind: Aggregate, ProductID: pid, ModelVersion: 3, Identifier: "temp",
			Parameters: Parameters{Threshold: new(8.0), ClearThreshold: new(5.0)},
			Aggregate:  &Window{MinSamples: 1, Operation: "MAX", Expression: "0 * * * *", TimeZone: "UTC", Length: time.Hour},
		}, true},
		{"invalid window", Spec{
			Kind: Aggregate, ProductID: pid, ModelVersion: 3, Identifier: "temp",
			Parameters: Parameters{Threshold: new(8.0), ClearThreshold: new(5.0)}, Aggregate: &Window{},
		}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := (Definition{Spec: test.spec}).Effective(nil)
			require.Equal(t, test.valid, err == nil)
		})
	}
}

func TestSecuritySubjects(t *testing.T) {
	for tc, valid := range testutil.SecurityMatrix() {
		src := Security{Source: tc.Source, Kind: tc.Kind, Scope: tc.Scope}
		spec := Spec{Kind: Platform, Platform: &src}
		require.Equal(t, valid, src.Valid(), tc)
		if !valid {
			require.ErrorIs(t, spec.validate(), ErrPolicy, tc)
			continue
		}
		require.NoError(t, spec.validate())
		require.Contains(t, (Definition{Spec: spec}).Permissions(), "alarm:security:read")
		tenant := idgen.NewString()
		src.SubjectID = tenant
		require.True(t, (Object{Platform: &src}).valid(tenant))
		require.Equal(t, src.Source == "pki", (Object{Platform: &src}).valid(idgen.NewString()))
		src.Source = "unknown"
		require.False(t, src.Valid())
	}
}

func TestSecurityPreviewArrivalBounds(t *testing.T) {
	at := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	source := Security{Source: "data", Kind: "QUOTA_NEAR_LIMIT", Scope: "QUOTA_RULES"}
	spec := Spec{Kind: Platform, Platform: &source}
	observed := source
	observed.SubjectID = idgen.NewString()
	first := Sample{Platform: &observed, EventTime: at, ReceiveTime: at.Add(30 * time.Second), Value: 90, Limit: 100}
	last := Sample{Platform: &observed, EventTime: at.Add(10 * time.Minute), ReceiveTime: first.ReceiveTime.Add(24 * time.Hour), Value: 80, Limit: 100}
	end, err := sampleWindow([]Sample{first, last}, time.Time{}, spec)
	require.NoError(t, err)
	require.Equal(t, last.ReceiveTime, end)
	_, err = sampleWindow([]Sample{first, last}, end.Add(time.Millisecond), spec)
	require.ErrorIs(t, err, ErrInvalid)
	_, err = sampleWindow([]Sample{last, first}, time.Time{}, spec)
	require.ErrorIs(t, err, ErrInvalid)
}

func TestTuple(t *testing.T) {
	dims := []Dimension{
		{Identifier: "door", Type: "BOOL"},
		{Identifier: "zone", Type: "INT", Minimum: -1, Maximum: 1},
		{Identifier: "probe", Type: "ENUM", Values: []string{"a", "b"}},
	}
	require.True(t, validDimensions(dims, true))
	require.False(t, validDimensions(dims, false))
	values := []string{"false", "0", "a"}
	raw, err := Tuple(dims, values)
	require.NoError(t, err)
	decoded, err := DecodeTuple(dims, raw)
	require.NoError(t, err)
	require.Equal(t, values, decoded)
	for n := range len(raw) {
		_, err = DecodeTuple(dims, raw[:n])
		require.Error(t, err)
	}
	_, err = DecodeTuple(dims, append(raw, 0))
	require.Error(t, err)
	for _, v := range [][]string{{"1", "0", "b"}, {"true", "-0", "a"}, {"true", "2", "b"}, {"true", "1", "x"}, {"true", "0"}} {
		_, err = Tuple(dims, v)
		require.Error(t, err)
	}
	require.Zero(t, (Dimension{Type: "INT", Minimum: math.MinInt64, Maximum: math.MaxInt64}).Cardinality())
	require.Equal(t, 64, (Dimension{Type: "INT", Minimum: math.MaxInt64 - 63, Maximum: math.MaxInt64}).Cardinality())
	require.Zero(t, (Dimension{Type: "ENUM", Values: []string{"x", "x"}}).Cardinality())
	dims[1].Maximum = 32
	require.False(t, validDimensions(dims, true))
}

func FuzzTuple(f *testing.F) {
	f.Add([]byte{1, 1, 0, 4, 't', 'r', 'u', 'e'})
	f.Add([]byte{0})
	f.Fuzz(func(t *testing.T, b []byte) {
		dims := []Dimension{{Type: "BOOL"}}
		out, err := DecodeTuple(dims, b)
		if err != nil {
			return
		}
		raw, err := Tuple(dims, out)
		require.NoError(t, err)
		require.Equal(t, b, raw)
	})
}

func roster() Roster {
	return Roster{
		TimeZone: "America/New_York", TZDB: cronexpr.Version, AnchorDate: "2026-01-05", Weeks: 1,
		Shifts:   []Shift{{Slot: Slot{Weekday: 7, StartMinute: 60, EndMinute: 180}, Week: 1, UserIDs: []string{idgen.NewString()}}},
		Fallback: []string{idgen.NewString()},
	}
}

func TestDaylightSavingRoster(t *testing.T) {
	r := roster()
	c, err := r.Compile()
	require.NoError(t, err)
	fall := time.Date(2026, time.November, 1, 5, 15, 0, 0, time.UTC)
	// 秋季回拨两次 01:15 的班次相同；春季跳过 02:00。
	require.Equal(t, r.Shifts[0].UserIDs, c.At(fall))
	require.Equal(t, r.Shifts[0].UserIDs, c.At(fall.Add(time.Hour)))
	spring := time.Date(2026, time.March, 8, 6, 59, 0, 0, time.UTC)
	require.Equal(t, r.Shifts[0].UserIDs, c.At(spring))
	require.Equal(t, r.Fallback, c.At(spring.Add(time.Minute)))
	r.Exceptions = []Period{{Start: fall.Add(30 * time.Second), End: fall.Add(time.Minute)}}
	c, err = r.Compile()
	require.NoError(t, err)
	require.Empty(t, c.At(r.Exceptions[0].Start))
	require.Equal(t, r.Shifts[0].UserIDs, c.At(r.Exceptions[0].End))
	intervals, err := c.Preview(fall, fall, fall.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, intervals, 3)
	require.Equal(t, r.Exceptions[0], intervals[1])
	_, err = c.Preview(fall, fall, fall.Add(15*24*time.Hour))
	require.ErrorIs(t, err, ErrSchedule)
}

func TestCalendarBounds(t *testing.T) {
	r := roster()
	r.Shifts[0].Slot = Slot{Weekday: 7, StartMinute: 23 * 60, EndMinute: 60}
	r.Shifts = append(r.Shifts, Shift{Week: 1, Slot: Slot{Weekday: 1, EndMinute: 60}, UserIDs: r.Fallback})
	_, err := r.Compile()
	require.ErrorIs(t, err, ErrSchedule)
	r.Shifts = r.Shifts[:1]
	r.TimeZone = "UTC"
	r.TZDB = ""
	c, err := r.Compile()
	require.NoError(t, err)
	t0 := time.Date(2026, time.January, 12, 0, 0, 0, 0, time.UTC)
	require.Equal(t, r.Shifts[0].UserIDs, c.At(t0))
	require.Equal(t, r.Fallback, c.At(t0.Add(time.Hour)))
	q := Quiet{
		PolicyID: idgen.NewString(), Reason: "维护", Weekly: &Weekly{Slot: r.Shifts[0].Slot, TimeZone: "UTC"},
		Start: t0.Add(-time.Hour), End: t0.Add(8 * 24 * time.Hour),
	}
	require.NoError(t, q.validate())
	for _, offset := range []time.Duration{-time.Hour, 0, time.Hour, 7 * 24 * time.Hour} {
		v, err := q.Matches(t0.Add(offset), q.PolicyID, "", 1)
		require.NoError(t, err)
		require.Equal(t, offset != time.Hour, v)
	}
	q.End = t0.Add(91 * 24 * time.Hour)
	require.ErrorIs(t, q.validate(), ErrSchedule)
	q.Weekly = nil
	require.ErrorIs(t, q.validate(), ErrSchedule)
	q.End = t0.Add(time.Hour)
	require.NoError(t, q.validate())
	r.Exceptions = []Period{{Start: t0, End: t0.Add(time.Hour)}, {Start: t0, End: t0.Add(2 * time.Hour)}}
	_, err = r.Compile()
	require.ErrorIs(t, err, ErrSchedule)
	require.Len(t, slices.Compact(r.Users()), 2)
}
