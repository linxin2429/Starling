//go:build integration

package server

import (
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
)

func TestRecheckDeadline(t *testing.T) {
	f := newFlow(t)
	start := time.Now()
	e := f.newMessage("property/post", `{"id":"slow","params":{"unknown":1}}`)
	e.ProductKey = "SlowConfig"
	e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
	f.send(t, e, false)
	good := f.newMessage("property/post", postBody)
	f.send(t, good, false)
	require.EqualValues(t, 6101, f.trace(t, e.Mid).Code)
	require.EqualValues(t, 200, f.trace(t, good.Mid).Code)
	require.GreaterOrEqual(t, f.resolveCalls.Load(), int32(2))
	require.Less(t, time.Since(start), 3*time.Second)
	f.verifyEmptyDLQ(t)
}

func TestEncodingDeadline(t *testing.T) {
	f := startFlow(t, func(f *flow) bool {
		f.config.Breaker.Pool.ProbeInterval = 4 * time.Second
		f.config.Breaker.Pool.MaxProbeInterval = 4 * time.Second
		return true
	})
	js := f.conn.JetStream()
	part := mq.Partition(f.device, 2)
	events, err := js.CreateOrUpdateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, part),
		jetstream.ConsumerConfig{Durable: "verify-timeouts", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	retry := mq.ScriptRetryStream(mq.StreamOptions{})
	retry.NoAck = true
	_, err = js.UpdateStream(t.Context(), retry)
	require.NoError(t, err)
	start := time.Now()
	f.encodeHang.Store(true)
	e := f.newMessage("model/up_raw", "encode-timeout")
	f.send(t, e, false)
	good := f.newMessage("property/post", postBody)
	f.send(t, good, false)
	require.EqualValues(t, 200, f.trace(t, good.Mid).Code)
	require.Equal(t, good.Topic+"_reply", f.downlink(t, 1).Topic)
	f.wait(t, mq.ScriptRetrySubject("p0", false), e.Mid, 1)
	require.Eventually(t, func() bool {
		return f.metric("iot_processor_messages_total", "retry") >= 1
	}, 5*time.Second, 25*time.Millisecond)
	require.Less(t, time.Since(start), 10*time.Second)
	f.encodeHang.Store(false)
	retry.NoAck = false
	_, err = js.UpdateStream(t.Context(), retry)
	require.NoError(t, err)
	require.Equal(t, "binary-ack", string(f.downlink(t, 2).Payload))
	info, err := events.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, info.NumPending)
	require.Nil(t, f.find(mq.EventSubject(part, mq.EventTypeProp, f.tenant, f.product), e.Mid, 2))
	f.verifyEmptyDLQ(t)
}
