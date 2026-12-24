package valkey

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	backfill "github.com/linxin2429/Starling/services/data/internal/biz/latest"
)

func TestValkeyPoints(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	input := []ingest.Point{
		{ID: "int", Value: int64(-8), Time: now},
		{ID: "fraction", Value: 0.37, Time: now.Add(-time.Second)},
		{ID: "text", Value: "开", Time: now},
		{ID: "json", Value: ingest.JSON("[1,2]"), Time: now},
		{ID: "bool", Value: true, Time: now},
	}
	points, err := toPoints(input)
	require.NoError(t, err)
	require.Len(t, points, len(input))
	for i, p := range points {
		assert.Equal(t, input[i].ID, p.GetPropertyId())
		assert.True(t, p.GetSampleTime().AsTime().Equal(input[i].Time))
	}
	assert.Equal(t, int64(-8), points[0].GetValue().GetIntValue())
	assert.Equal(t, 0.37, points[1].GetValue().GetDoubleValue())
	assert.Equal(t, "开", points[2].GetValue().GetStringValue())
	assert.Equal(t, "[1,2]", points[3].GetValue().GetJsonValue())
	assert.True(t, points[4].GetValue().GetBoolValue())
	input[1].Value = []byte("不支持")
	s := Store{}
	_, err = s.Apply(t.Context(), ingest.Device{}, input)
	require.ErrorIs(t, err, ingest.ErrInvalid)
	require.ErrorIs(t, s.MarkBackfilled(t.Context(), ingest.Device{}, input), ingest.ErrInvalid)
	require.ErrorIs(t, classifyLatest(latest.ErrUnavailable), backfill.ErrUnavailable)
	require.ErrorIs(t, classifyLatest(context.Canceled), context.Canceled)
}
