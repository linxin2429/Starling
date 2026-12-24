package query

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestPlanWindows(t *testing.T) {
	start := time.Date(2026, 3, 7, 6, 0, 0, 0, time.UTC)
	const day = 24 * time.Hour
	for _, tt := range []struct {
		zone          string
		width, offset time.Duration
		count         int
	}{
		{"Asia/Shanghai", day, 16 * time.Hour, 4},
		{"America/New_York", day, 5 * time.Hour, 4},
		{"Asia/Kolkata", time.Hour, 30 * time.Minute, 73},
		{"", 366 * day, 0, 1},
		{"UTC", day, 0, 4},
	} {
		r := AggregateRequest{Range: Range{Start: start, End: start.Add(3 * day)}, TimeZone: tt.zone, Interval: tt.width}
		w, err := PlanWindows(r)
		require.NoError(t, err)
		require.Equal(t, tt.offset, w.Offset)
		require.Equal(t, tt.count, w.Count)
		require.LessOrEqual(t, w.First, start.UnixMilli())
		require.Greater(t, w.First+w.Step, start.UnixMilli())
		require.Zero(t, (w.First-w.Offset.Milliseconds())%tt.width.Milliseconds())
	}
	const second = time.Second
	r := AggregateRequest{
		Range: Range{Start: start, End: start.Add(10000 * second)}, Interval: second,
		Paths: []string{"Temp"}, DeviceIDs: []uuid.UUID{idgen.New()}, Functions: []Function{Count, Maximum, First, Last, Sum},
	}
	w, err := PlanWindows(r)
	require.NoError(t, err)
	require.Equal(t, 10000, w.Count)
	r.Functions = append(r.Functions, Spread)
	_, err = PlanWindows(r)
	require.ErrorIs(t, err, biz.ErrQueryPointsExceeded)
	require.Equal(t, "60000", errorx.From(err).Metadata()["requested"])
	r.End = r.End.Add(time.Nanosecond)
	_, err = PlanWindows(r)
	require.ErrorIs(t, err, biz.ErrQueryPointsExceeded)
	require.Equal(t, "10000", errorx.From(err).Metadata()["limit"])
	r.End = start
	_, err = PlanWindows(r)
	require.Error(t, err)
	for _, tz := range []string{"Local", "../etc", "invalid-zone"} {
		r.TimeZone = tz
		_, err = PlanWindows(r)
		require.Error(t, err)
	}
	for _, width := range []time.Duration{0, 500 * time.Millisecond, second + time.Nanosecond, 367 * day} {
		r.Interval = width
		_, err = PlanWindows(r)
		require.Error(t, err)
	}
}

func TestResolveColumnTypes(t *testing.T) {
	for _, typ := range []tsl.Type{tsl.TypeInt, tsl.TypeLong, tsl.TypeFloat, tsl.TypeDouble, tsl.TypeBool, tsl.TypeEnum, tsl.TypeDate, tsl.TypeText} {
		dir := schema.Directory{"a": {Columns: []schema.Field{{Name: "c_a", Type: typ}}}}
		number := typ == tsl.TypeInt || typ == tsl.TypeLong || typ == tsl.TypeFloat || typ == tsl.TypeDouble
		for fn := Average; fn <= Difference; fn++ {
			for _, mode := range []Fill{None, Linear} {
				col, err := ResolveColumn(dir, "a", []Function{fn}, mode)
				allowed := number || mode != Linear && (fn == Count || fn == First || fn == Last || typ == tsl.TypeDate && (fn == Minimum || fn == Maximum))
				if !allowed {
					require.ErrorIs(t, err, biz.ErrAggregationUnsupported)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, typ, col.Type)
			}
		}
	}
	dir := schema.Directory{"obj": {Columns: []schema.Field{{Field: "X", Name: "c_x", Type: tsl.TypeInt}}}, "arr": {Ext: tsl.ExtJSON}}
	for _, path := range []string{"obj", "arr"} {
		_, err := ResolveColumn(dir, path, []Function{Count}, None)
		require.ErrorIs(t, err, biz.ErrAggregationUnsupported)
	}
	for _, path := range []string{"obj.", "obj.x", "absent"} {
		_, err := ResolveColumn(dir, path, []Function{Count}, None)
		require.ErrorIs(t, err, biz.ErrPropertyNotFound)
	}
	_, err := ResolveColumn(dir, "obj.X", []Function{0}, None)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
}

func FuzzResolveColumn(f *testing.F) {
	dir := schema.Directory{
		"m:Temp": {Columns: []schema.Field{{Name: "c_m_temp", Type: tsl.TypeInt}}},
		"m":      {Columns: []schema.Field{{Name: "c_m__temp", Field: "Temp", Type: tsl.TypeFloat}}},
		"m:obj":  {Columns: []schema.Field{{Name: "c_m_obj__x", Field: "X", Type: tsl.TypeLong}}},
		"ext":    {Ext: tsl.ExtText},
	}
	want := map[string]string{"m:Temp": "c_m_temp", "m.Temp": "c_m__temp", "m:obj.X": "c_m_obj__x"}
	for _, path := range []string{"m:Temp", "m.Temp", "m:obj.X", "m:temp", "m.", "ext", "m", "m:obj.X.x", "\""} {
		f.Add(path)
	}
	f.Fuzz(func(t *testing.T, path string) {
		col, err := ResolveColumn(dir, path, []Function{Count}, None)
		name, ok := want[path]
		if (err == nil) != ok || col.Name != name {
			t.Fatalf("路径 %q 的匹配结果有误：%+v，%v", path, col, err)
		}
	})
}

func TestSummaryAndLinearPrecision(t *testing.T) {
	a := summary{}
	a.add(Bucket{Min: 3.0, Max: 7.0, First: 3.0, Last: 7.0, Count: 2, Sum: 10, FirstTS: 4, LastTS: 14, TWA: 5})
	a.add(Bucket{Min: -1.0, Max: 9.0, First: -1.0, Last: 9.0, Count: 2, Sum: 8, FirstTS: 1, LastTS: 21, TWA: 2})
	for fn, want := range map[Function]any{
		Minimum: -1.0, Maximum: 9.0, First: -1.0, Last: 9.0, Sum: 18.0, Average: 4.5,
		Spread: 10.0, Difference: 10.0, TimeWeighted: 3.0, Count: int64(4),
	} {
		require.Equal(t, want, a.value(fn))
	}
	b := summary{}
	x, y := int64(math.MaxInt64-4), int64(math.MaxInt64-1)
	b.add(Bucket{Count: 1, First: x, Last: x, Min: x, Max: x, TWA: 2})
	b.add(Bucket{Count: 1, First: y, Last: y, Min: y, Max: y, TWA: 6, FirstTS: 1, LastTS: 1})
	require.Equal(t, 4.0, b.value(TimeWeighted))
	require.Equal(t, 3.0, b.value(Spread))
	require.Equal(t, 3.0, b.value(Difference))
	require.Equal(t, math.Exp2(64), difference(int64(math.MaxInt64), int64(math.MinInt64)))
	require.Equal(t, y-1, interpolate(x, y, 1, 2))
	require.Equal(t, int64(-2), interpolate(int64(-1), int64(-2), 1, 2))
	require.Equal(t, 3.5, interpolate(3.0, 4.0, 1, 2))
}

func TestAggregateFillAndBudget(t *testing.T) {
	f := sampleData(t)
	empty := idgen.New()
	f.devices[empty] = f.pid
	start := f.now.Add(-5 * time.Second)
	f.buckets = map[string][]Bucket{
		"old": {{DeviceID: f.device, TS: start.Add(time.Second).UnixMilli(), Count: 2, First: int64(3)}},
		"new": {{DeviceID: f.device, TS: start.Add(3 * time.Second).UnixMilli(), Count: 1, First: int64(10)}},
	}
	r := AggregateRequest{
		Actor: f.actor, ProductID: f.pid, DeviceIDs: []uuid.UUID{f.device, empty},
		Paths: []string{"Temp"}, Functions: []Function{First, Count}, Range: Range{Start: start, End: f.now}, Interval: time.Second,
	}
	for mode, want := range map[Fill][]any{
		None: {int64(3), int64(10)}, Null: {nil, int64(3), nil, int64(10), nil},
		Previous: {nil, int64(3), int64(3), int64(10), int64(10)},
		Next:     {int64(3), int64(3), int64(10), int64(10), nil},
		Linear:   {nil, int64(3), int64(7), int64(10), nil},
	} {
		r.Fill = mode
		out, err := f.svc.Aggregate(t.Context(), r)
		require.NoError(t, err)
		require.Len(t, out, 4)
		require.Len(t, out[0].Samples, len(want))
		for i, v := range want {
			require.Equal(t, v, out[0].Samples[i].Value)
		}
		if mode != None {
			require.Equal(t, int64(0), out[1].Samples[2].Value)
		}
		require.Empty(t, out[2].Samples)
		require.Empty(t, out[3].Samples)
	}
	check := func(want error) { t.Helper(); _, err := f.svc.Aggregate(t.Context(), r); require.ErrorIs(t, err, want) }
	f.errorTD = biz.ErrTimeout
	check(biz.ErrTimeout)
	total := f.queries.Load()
	r.Paths = []string{"missing"}
	check(biz.ErrPropertyNotFound)
	f.catErr = biz.ErrUnavailable
	check(biz.ErrUnavailable)
	r.Start = f.now.Add(-999 * 24 * time.Hour)
	check(biz.ErrQueryPointsExceeded)
	r.Interval = 24 * time.Hour
	check(biz.ErrQueryRangeExceeded)
	f.dbs = nil
	check(biz.ErrUnavailable)
	r.ProductID = idgen.New()
	check(biz.ErrDeviceNotFound)
	require.Equal(t, total, f.queries.Load())
}
