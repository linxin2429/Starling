package valkey

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/testutil/redistest"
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
	server := miniredis.RunT(t)
	cfg := cache.DefaultConfig("data-writer-test")
	cfg.Addrs, cfg.MaxRetries = []string{server.Addr()}, -1
	client, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	s := Store{Writer: latest.NewWriter(client)}
	report := func(points ...ingest.Point) backfill.Report {
		return backfill.Report{
			Trigger: backfill.Trigger{Device: ingest.Device{TenantID: uuid.New(), DeviceID: uuid.New()}},
			Points:  points,
		}
	}
	reports := []backfill.Report{report(input...), report(input[0]), report(input[2])}
	require.NoError(t, s.MarkBackfilled(t.Context(), reports[2].Device, nil))
	merged := s.Apply(t.Context(), reports)
	require.Len(t, merged, len(reports))
	require.ErrorIs(t, merged[0].Err, ingest.ErrInvalid)
	require.Equal(t, []backfill.Merged{{}, {Complete: true}}, merged[1:])
	require.False(t, server.Exists(latest.Key(reports[0].TenantID, reports[0].DeviceID)))
	redistest.Disconnect(server)
	merged = s.Apply(t.Context(), reports)
	require.NotErrorIs(t, merged[0].Err, backfill.ErrUnavailable)
	require.ErrorIs(t, merged[1].Err, backfill.ErrUnavailable)
	require.ErrorIs(t, merged[2].Err, backfill.ErrUnavailable)
	require.ErrorIs(t, s.MarkBackfilled(t.Context(), ingest.Device{}, input), ingest.ErrInvalid)
	require.ErrorIs(t, classifyLatest(latest.ErrUnavailable), backfill.ErrUnavailable)
	require.ErrorIs(t, classifyLatest(context.Canceled), context.Canceled)
}
