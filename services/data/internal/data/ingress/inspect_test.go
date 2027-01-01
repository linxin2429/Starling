package ingress

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

func TestInspectRejectsAmbiguousViews(t *testing.T) {
	t.Parallel()
	in := Inspector{Baseline: &proof.Baseline{Uplink: []proof.Position{{}}}}
	before := make([]inspection, 4)
	after := make([]inspection, 4)
	after[0].Leaders = []string{"changed"}
	_, err := in.compose(coverage.Sample{}, before, after)
	require.Error(t, err)
	after[0].Leaders = nil
	before[1].Track.Tail = 7
	_, err = in.compose(coverage.Sample{}, before, after)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	want := mq.EventsStream(0, mq.StreamOptions{Replicas: 1})
	bad := want
	bad.Subjects = []string{"iot.evt.1.>"}
	require.Error(t, verifyStreamConfig(&bad, &want))
	bad = want
	bad.Sealed = true
	require.Error(t, verifyStreamConfig(&bad, &want))
	sub := consumer{Name: "test", Filters: []string{"iot.up.>"}, AckWait: int64(time.Second), MaxDeliver: 8, MaxPending: 1}
	info := &jetstream.ConsumerInfo{Created: time.Unix(1, 0), Config: jetstream.ConsumerConfig{
		Durable: sub.Name, FilterSubject: "iot.up.>", AckWait: time.Second, MaxDeliver: mq.ServerMaxDeliver, MaxAckPending: 1,
		AckPolicy: jetstream.AckExplicitPolicy,
	}}
	require.NoError(t, checkConsumer(&sub, info))
	info.Config.HeadersOnly = true
	require.Error(t, checkConsumer(&sub, info))
	info.Config.HeadersOnly = false
	info.Config.FilterSubject = "iot.up.0"
	require.Error(t, checkConsumer(&sub, info))
}

// 两级遥测日志接在回执流之后，截点向量前一半仍是原有来源。
func TestComposeLogs(t *testing.T) {
	t.Parallel()
	now := time.Unix(100, 0)
	in := Inspector{
		Clock:    clock.NewFake(now),
		Baseline: &proof.Baseline{Uplink: []proof.Position{{}, {}}},
	}
	names := []string{
		"UPLINK_0", "UPLINK_1", "SCRIPT_RETRY", "EVENTS_0", "EVENTS_1", "INGEST_RECEIPTS",
		"TELEMETRY_RAW_0", "TELEMETRY_RAW_1", "TELEMETRY_0", "TELEMETRY_1",
	}
	views := make([]inspection, len(names))
	for k, name := range names {
		views[k] = inspection{Leaders: []string{"n1"}, Track: coverage.Track{
			Stream: name, CreatedAt: now, Tail: int64(k + 1), Digest: [32]byte{byte(k + 1)}, Consumers: []byte("[]"),
		}}
	}
	got, err := in.compose(coverage.Sample{At: now, Processed: []int64{7, 0}}, views, views)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 7, 8}, got.Uplink)
	require.Equal(t, []int64{4, 5, 9, 10}, got.Events)
	require.EqualValues(t, 3, got.Retry)
	require.Len(t, got.Tracks, 9)
	require.NotContains(t, []string{got.Tracks[2].Stream, got.Tracks[5].Stream}, "INGEST_RECEIPTS")

	_, err = in.compose(coverage.Sample{At: now, Processed: []int64{8, 0}}, views, views)
	require.ErrorIs(t, err, coverage.ErrIdentity, "来源位置超过原始日志末尾说明日志已被重建")

	got, err = in.compose(coverage.Sample{At: now}, views[:6], views[:6])
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, got.Uplink)
	require.Equal(t, []int64{4, 5}, got.Events)
	require.Len(t, got.Tracks, 5)
}
