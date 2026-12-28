//go:build integration

package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// TestEventsPartitionLoss 不订阅 core 事件。删除流后该分区无响应者，与 NATS 选主时的发布失败一致。
func TestEventsPartitionLoss(t *testing.T) {
	f := startFlow(t, func(*flow) bool { return false })
	part := mq.Partition(f.device, 2)
	js := f.conn.JetStream()
	up, err := js.Consumer(t.Context(), mq.PartitionStreamName(mq.StreamUplink, part), "processor-uplink")
	require.NoError(t, err)
	for i, outage := range []time.Duration{5 * time.Second, 13 * time.Second} {
		before, err := up.Info(t.Context())
		require.NoError(t, err)
		cfg := mq.EventsStream(part, mq.StreamOptions{})
		require.NoError(t, js.DeleteStream(t.Context(), cfg.Name))
		until := time.NewTimer(outage)
		e := f.debugMessage("property/post", fmt.Sprintf(`{"id":"outage%d","params":{"power":8}}`, i))
		f.send(t, e, false)
		f.checkOtherPartition(t, part)
		<-until.C
		f.circuit(t, "events", i != 0)
		require.Nil(t, f.find(mq.TraceSubject(part), e.Mid, 1))
		// 先恢复保留事件的 consumer，再接回发布主题，避免 Interest 策略丢掉两步间的事件。
		empty := cfg
		empty.Subjects = []string{"test.restoring.events"}
		stream, err := js.CreateStream(t.Context(), empty)
		require.NoError(t, err)
		recipient, err := stream.CreateOrUpdateConsumer(t.Context(), jetstream.ConsumerConfig{
			Durable: "verify-restored", AckPolicy: jetstream.AckExplicitPolicy,
		})
		require.NoError(t, err)
		_, err = js.UpdateStream(t.Context(), cfg)
		require.NoError(t, err)
		f.circuit(t, "events", false)
		require.EqualValues(t, 200, f.trace(t, e.Mid).Code)
		info, err := recipient.Info(t.Context())
		require.NoError(t, err)
		require.EqualValues(t, 1, info.NumPending)
		n := deliveriesAfter(t, up, before.Delivered.Consumer)
		require.GreaterOrEqual(t, n, uint64(2))
		require.LessOrEqual(t, n, uint64(6))
		t.Logf("EVENTS_%d 中断 %s，目标消息投递 %d 次", part, outage, n)
		f.verifyEmptyDLQ(t)
	}
}

func deliveriesAfter(t *testing.T, consumer jetstream.Consumer, initial uint64) uint64 {
	t.Helper()
	var count uint64
	require.Eventually(t, func() bool {
		info, err := consumer.Info(t.Context())
		if err != nil || info.NumAckPending != 0 || info.NumPending != 0 {
			return false
		}
		count = info.Delivered.Consumer - initial
		return count > 0
	}, 5*time.Second, 25*time.Millisecond)
	return count
}

func (f *flow) checkOtherPartition(t *testing.T, part int) {
	t.Helper()
	other := idgen.New()
	for mq.Partition(other, 2) == part {
		other = idgen.New()
	}
	e := f.newMessage("property/post", postBody)
	e.DeviceId, e.Node, e.ConnectionId = other.String(), "", ""
	f.sendTo(t, e, mq.UplinkSubject(1-part))
	// 实时推送在事件得到 PubAck 之后发出。
	require.Eventually(t, func() bool {
		return f.find(mq.RealtimeSubject(f.tenant, mq.EventTypeProp), e.Mid, 1) != nil
	}, 3*time.Second, 25*time.Millisecond)
	f.circuit(t, "events", false)
}

// TestScriptRetryFull 把一条等待池恢复的消息留在 SCRIPT_RETRY 中，再用容量限制制造转存失败。
// 恢复池后必须先消费已转存的消息，才能自动解除主消费的暂停。
func TestScriptRetryFull(t *testing.T) {
	f := newFlow(t)
	f.down.Store(true)
	js := f.conn.JetStream()
	retry, err := js.Stream(t.Context(), mq.StreamScriptRetry)
	require.NoError(t, err)
	first := f.newMessage("model/up_raw", "held")
	f.send(t, first, false)
	f.wait(t, mq.ScriptRetrySubject("p0", false), first.Mid, 1)
	var full jetstream.StreamConfig
	require.Eventually(t, func() bool {
		info, err := retry.Info(t.Context())
		if err != nil || info.State.Msgs != 1 || info.State.Bytes > 1<<30 {
			return false
		}
		full = info.Config
		full.MaxBytes = int64(info.State.Bytes) + 1
		return true
	}, 5*time.Second, 25*time.Millisecond)
	_, err = js.UpdateStream(t.Context(), full)
	require.NoError(t, err)
	second := f.debugMessage("model/up_raw", "overflow")
	f.send(t, second, false)
	f.circuit(t, "script_retry", true)
	require.Nil(t, f.find(mq.TraceSubject(mq.Partition(f.device, 2)), second.Mid, 1))
	f.down.Store(false)
	f.event(t, mq.EventTypeProp, first.Mid)
	f.circuit(t, "script_retry", false)
	require.EqualValues(t, 200, f.trace(t, second.Mid).Code)
	info, err := retry.Info(t.Context())
	require.NoError(t, err)
	require.Zero(t, info.State.Msgs)
	f.verifyEmptyDLQ(t)
}
