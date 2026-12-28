package ingress

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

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
		Durable: sub.Name, FilterSubject: "iot.up.>", AckWait: time.Second, MaxDeliver: 8, MaxAckPending: 1,
		AckPolicy: jetstream.AckExplicitPolicy,
	}}
	require.NoError(t, checkConsumer(&sub, info))
	info.Config.HeadersOnly = true
	require.Error(t, checkConsumer(&sub, info))
	info.Config.HeadersOnly = false
	info.Config.FilterSubject = "iot.up.0"
	require.Error(t, checkConsumer(&sub, info))
}
