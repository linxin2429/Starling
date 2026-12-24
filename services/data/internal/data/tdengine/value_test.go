package tdengine

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestColumnValue(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		typ       tsl.Type
		src, want any
	}{
		{tsl.TypeInt, int(6), int64(6)},
		{tsl.TypeEnum, int32(2), int64(2)},
		{tsl.TypeLong, int64(9), int64(9)},
		{tsl.TypeBool, true, true},
		{tsl.TypeDouble, 1.23, 1.23},
		{tsl.TypeFloat, float32(0.123), 0.123},
		{tsl.TypeText, []byte("温度"), "温度"},
		{tsl.TypeText, "开", "开"},
		{tsl.TypeText, nil, nil},
		{tsl.TypeFloat, math.NaN(), nil},
		{tsl.TypeFloat, math.Inf(-1), nil},
		{tsl.TypeFloat, math.MaxFloat64, nil},
		{tsl.TypeDouble, 2, nil},
		{tsl.TypeDate, 0.5, nil},
		{tsl.TypeStruct, true, nil},
		{tsl.TypeBool, "true", nil},
	} {
		got, err := ColumnValue(tc.typ, tc.src)
		if tc.want == nil && tc.src != nil {
			require.ErrorIs(t, err, schema.ErrInvalidSchema)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, tc.want, got)
	}
}

func TestAssemble(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	values := map[string]sample{
		"a":   {time: now, value: 1.25},
		"b":   {time: now, value: true},
		"c":   {time: now.Add(-time.Second), value: "旧"},
		"d":   {time: now, value: int64(7)},
		"bad": {time: now, value: []byte("bad")},
	}
	fields := []schema.Field{{Name: "a", Field: "A"}, {Name: "b", Field: "B"}, {Name: "c", Field: "C"}, {Name: "d", Field: "D"}}
	result, err := assemble(fields, values)
	require.NoError(t, err)
	assert.Equal(t, now, result.SampleTime)
	assert.Equal(t, `{"A":1.25,"B":true,"D":7}`, result.Value.GetJsonValue())
	for _, name := range []string{"a", "b", "c", "d", "missing", "bad"} {
		v, err := assemble([]schema.Field{{Name: name}}, values)
		if name == "bad" {
			require.ErrorIs(t, err, schema.ErrInvalidSchema)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, values[name].time, v.SampleTime)
		assert.Equal(t, name == "missing", v.Value == nil)
	}
	_, err = Latest(t.Context(), nil, LatestRequest{})
	require.ErrorIs(t, err, tdx.ErrInvalidQuery)
	count := 0
	req := LatestRequest{Pending: func(<-chan struct{}) { count++ }}
	req.pending(nil)
	done := make(chan struct{})
	req.pending(done)
	close(done)
	req.pending(done)
	assert.Equal(t, 1, count)
}
