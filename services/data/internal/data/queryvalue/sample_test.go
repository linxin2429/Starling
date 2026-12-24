package queryvalue

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func TestSamples(t *testing.T) {
	const text = `{"raw":true}`
	for _, tt := range []struct {
		in   *eventv1.PropertyValue
		want any
	}{
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_IntValue{IntValue: 999}}, int64(999)},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 1.2}}, 1.2},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_BoolValue{BoolValue: false}}, false},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_StringValue{StringValue: text}}, text},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: text}}, query.JSON(text)},
	} {
		got, err := Samples(map[string]latest.Value{"x": {SampleTime: time.UnixMilli(1000), Value: tt.in}})
		require.NoError(t, err)
		require.Equal(t, query.Sample{TS: 1000, Value: tt.want}, got["x"])
	}
	_, err := Samples(map[string]latest.Value{"x": {}})
	require.ErrorIs(t, err, biz.ErrUnavailable)
}
