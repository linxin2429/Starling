package analytics

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestInterpolationReference(t *testing.T) {
	f := setup(t)
	f.rows["old"] = []Sample{point(0, 1), point(20, 4), point(30, 9)}
	r := f.grid()
	for _, tc := range []struct {
		mode    Mode
		gap     time.Duration
		want    any
		quality Quality
	}{
		{Linear, 20, int64(3), FromBoth}, {Linear, 19, nil, Missing}, {Previous, 10, int64(1), FromLeft}, {Next, 10, int64(4), FromRight},
	} {
		r.Mode, r.Gap = tc.mode, tc.gap*time.Second
		out, err := f.service.Interpolate(t.Context(), r)
		require.NoError(t, err)
		require.Len(t, out, 1)
		require.Len(t, out[0].Points, 3)
		p := out[0].Points
		require.Equal(t, Observed, p[0].Quality)
		require.Equal(t, tc.want, p[1].Value)
		require.Equal(t, tc.quality, p[1].Quality)
		require.Equal(t, int64(4), p[2].Value)
	}
	r.Range = interval(1, 30)
	out, err := f.service.Interpolate(t.Context(), r)
	require.NoError(t, err)
	require.EqualValues(t, 30000, out[0].Points[2].Right)
	f.rows = nil
	out, err = f.service.Interpolate(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, Missing, out[0].Points[2].Quality)
}

func TestBlendWidensIntegers(t *testing.T) {
	for _, tc := range []struct{ l, r, v any }{
		{int64(math.MinInt64), int64(math.MaxInt64), int64(-1)},
		{int64(math.MaxInt64), int64(math.MaxInt64 - 1), int64(math.MaxInt64)},
		{int64(-1), int64(-4), int64(-3)},
		{math.MaxFloat64, math.MaxFloat64, math.MaxFloat64},
		{-math.MaxFloat64, math.MaxFloat64, float64(0)},
	} {
		v, err := blend(observation{ts: -100000, value: tc.l}, observation{ts: 100000, value: tc.r}, 0)
		require.NoError(t, err)
		require.Equal(t, tc.v, v)
	}
	for _, bad := range [][2]any{{true, false}, {int64(1), 2.0}, {2.0, nil}, {math.Inf(1), 1.0}} {
		_, err := blend(observation{value: bad[0]}, observation{value: bad[1], ts: 10}, 5)
		require.Error(t, err)
	}
}

func TestPhysicalPagesAndFailure(t *testing.T) {
	f := setup(t)
	for i := range 2001 {
		f.rows["old"] = append(f.rows["old"], Sample{Cursor: query.Cursor{TS: time.UnixMilli(int64(i))}, Value: int64(i)})
	}
	f.rows["new"] = []Sample{point(1, 9999)}
	read := DeviceRead(f.actor.TenantID, f.device.Target, interval(0, 5), schema.Field{})
	st := f.service.stream(second(200))
	var got []int64
	emit := func(x Sample) error { got = append(got, x.Value.(int64)); return nil }
	require.NoError(t, st.Walk(t.Context(), read, f.proof.Databases, emit))
	require.Len(t, got, 2001)
	require.EqualValues(t, 9999, got[1000])
	require.Equal(t, 2002, st.Used)
	st.Used = MaxScanned - 1
	require.ErrorIs(t, st.Walk(t.Context(), read, f.proof.Databases, emit), biz.ErrQueryPointsExceeded)
	f.err = biz.ErrUnavailable
	_, err := f.service.Interpolate(t.Context(), f.grid())
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.err = nil
	f.change = 1
	_, err = f.service.Interpolate(t.Context(), f.grid())
	require.NoError(t, err)
	f.change = 100
	_, err = f.service.Interpolate(t.Context(), f.grid())
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.change = 0
	f.proofErr = biz.ErrIngestPending
	_, err = f.service.Analyze(t.Context(), f.state())
	require.ErrorIs(t, err, biz.ErrIngestPending)
	f.proofErr = nil
	f.proof.CompleteFrom = second(1)
	_, err = f.service.Analyze(t.Context(), f.state())
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}

func TestValidation(t *testing.T) {
	f := setup(t)
	for _, p := range []StateParams{
		{},
		{Gap: time.Second, Connectivity: true, Path: "id"},
		{Gap: time.Second, Path: "id", StopEvent: "stop"},
		{Gap: time.Second, StopEvent: "x", StartEvent: "x"},
	} {
		require.Error(t, p.validate())
	}
	for _, tc := range []struct {
		kind   tsl.Type
		values []string
	}{
		{tsl.TypeBool, []string{"0"}},
		{tsl.TypeInt, []string{"001"}},
		{tsl.TypeInt, []string{"2147483648"}},
		{tsl.TypeDouble, nil},
		{tsl.TypeBool, []string{"true", "true"}},
	} {
		_, err := runningSet(tc.kind, tc.values)
		require.Error(t, err)
	}
	r := f.grid()
	r.End = second(110000)
	require.ErrorIs(t, r.Validate(1, 1), biz.ErrQueryPointsExceeded)
	require.Error(t, r.Validate(999, 1))
	r.Step = time.Millisecond
	require.Error(t, r.Validate(1, 1))
	require.Error(t, ValidateRange(interval(0, 10), second(9), time.Hour))
	require.Error(t, ValidateKeys([]string{"x", "x"}, 2))
	require.Error(t, ValidateKeys([]int{}, 1))
	b := newStates(f.state().StateParams, nil)
	b.points = 10000
	require.ErrorIs(t, b.add(observation{ts: 1, value: false}), biz.ErrQueryPointsExceeded)
	require.ErrorIs(t, b.seed(coverage.Prefix{CutAt: second(-1), Rank: 4}), biz.ErrCoverageIncomplete)
}

func FuzzStateCover(f *testing.F) {
	f.Add([]byte{1, 2, 3, 0, 4, 5})
	f.Fuzz(func(t *testing.T, series []byte) {
		b := newStates(StateParams{Range: interval(0, 60), Gap: 1500 * time.Millisecond}, map[any]bool{true: true})
		for i, x := range series[:min(64, len(series))] {
			if x == 0 {
				continue
			}
			require.NoError(t, b.add(observation{ts: int64(i-2) * 1000, value: x%2 == 1}))
		}
		out, err := b.finish()
		require.NoError(t, err)
		at := int64(0)
		for _, seg := range out.Segments {
			require.Equal(t, at, seg.Start)
			require.Greater(t, seg.End, seg.Start)
			at = seg.End
		}
		require.EqualValues(t, 60000, at)
		require.Equal(t, at, out.Unknown+out.Running+out.Stopped)
	})
}

func TestAnchorAtQueryTime(t *testing.T) {
	f := setup(t)
	f.rows["old"] = []Sample{point(180, 2), point(200, 6), point(201, 10)}
	r := f.grid()
	r.Range = interval(180, 200)
	for _, tc := range []struct {
		mode  Mode
		want  int64
		right bool
	}{{Next, 6, true}, {Linear, 4, true}, {Previous, 2, false}} {
		r.Mode = tc.mode
		out, err := f.service.Interpolate(t.Context(), r)
		require.NoError(t, err)
		require.Len(t, out[0].Points, 2)
		p := out[0].Points[1]
		require.Equal(t, tc.want, p.Value)
		require.Equal(t, tc.right, out[0].LookaheadClipped)
		if tc.right {
			require.EqualValues(t, 200000, p.Right)
		}
	}
	f.rows["old"] = []Sample{point(201, 10)}
	r.Mode = Next
	out, err := f.service.Interpolate(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, Missing, out[0].Points[1].Quality)
}

func TestProofBoundsFollowAnchorDirection(t *testing.T) {
	r := setup(t).grid()
	for _, tc := range []struct {
		mode Mode
		want query.Range
	}{{Linear, interval(-5, 50)}, {Previous, interval(-5, 30)}, {Next, interval(0, 50)}} {
		r.Mode = tc.mode
		a, b := r.anchorBounds(second(-5), second(90))
		require.Equal(t, tc.want, query.Range{Start: a, End: b})
	}
}
