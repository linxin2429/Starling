//go:build integration

package server

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 每个窗口只有一条新消息，连续 10 轮取 durable 投递序号增量的最大值。
func (f *flow) track(t *testing.T, durable string, maxDelivered uint64) func() {
	t.Helper()
	stream := mq.PartitionStreamName(mq.StreamUplink, mq.Partition(f.device, 2))
	switch durable {
	case "processor-timer":
		stream = mq.StreamTimers
	case "processor-script-p0":
		stream = mq.StreamScriptRetry
	}
	c, err := f.conn.JetStream().Consumer(t.Context(), stream, durable)
	require.NoError(t, err)
	last := c.CachedInfo().Delivered.Consumer
	var peak uint64
	t.Cleanup(func() { t.Logf("%s 最大投递次数 %d", durable, peak) })
	return func() {
		t.Helper()
		n := deliveriesAfter(t, c, last)
		peak = max(peak, n)
		require.LessOrEqual(t, n, maxDelivered)
		last += n
	}
}

func (f *flow) dueTimer(t *testing.T) string {
	t.Helper()
	e := f.disconnect(5 * time.Second)
	b, err := proto.Marshal(e)
	require.NoError(t, err)
	id := idgen.New()
	timer := &eventv1.TimerFired{
		FireId: id.String(), TenantId: e.TenantId, Owner: "processor", Kind: "debounce", Key: e.DeviceId,
		Version: e.Epoch, FireTime: timestamppb.Now(), ScheduleTime: e.ReceiveTime, Payload: b,
	}
	_, err = f.pub.Publish(t.Context(), mq.Event{
		Type: mq.CETypeTimerFired, ID: id, Tenant: f.tenant, Time: timer.FireTime.AsTime(), Payload: timer,
		Subject: mq.TimerSubject("processor", "debounce"),
	})
	require.NoError(t, err)
	return e.Mid
}

func (f *flow) metric(name, label string) float64 {
	groups, err := f.h.app.Metrics().Gather()
	if err != nil {
		return -1
	}
	for _, group := range groups {
		if group.GetName() != name {
			continue
		}
		for _, metric := range group.Metric {
			value := metric.GetGauge().GetValue()
			if metric.GetCounter() != nil {
				value = metric.GetCounter().GetValue()
			}
			if label == "" {
				return value
			}
			for _, pair := range metric.Label {
				if pair.GetValue() == label {
					return value
				}
			}
		}
	}
	return -1
}

func (f *flow) circuit(t *testing.T, key string, active bool) {
	t.Helper()
	name := "iot_processor_circuit_open"
	if key == "product" {
		name, key = "iot_processor_product_circuit_open", ""
	}
	var want float64
	if active {
		want = 1
	}
	require.Eventually(t, func() bool {
		return f.metric(name, key) == want
	}, 8*time.Second, 25*time.Millisecond, "%s %s 没有切换为 %v", name, key, active)
}

func (f *flow) verifyEmptyDLQ(t *testing.T) {
	t.Helper()
	js := f.conn.JetStream()
	stream, err := js.Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	info, err := stream.Info(t.Context())
	require.NoError(t, err)
	require.Zero(t, info.State.Msgs)
}

func (f *flow) checkFull(t *testing.T) {
	uplink, timer := f.track(t, "processor-uplink", 3), f.track(t, "processor-timer", 3)
	part := mq.Partition(f.device, 2)
	cfg := mq.EventsStream(part, mq.StreamOptions{})
	js := f.conn.JetStream()
	member, err := js.CreateOrUpdateConsumer(t.Context(), cfg.Name, jetstream.ConsumerConfig{
		Durable: "verify-events", AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	for i := range 10 {
		info, err := js.Stream(t.Context(), cfg.Name)
		require.NoError(t, err)
		state, err := info.Info(t.Context())
		require.NoError(t, err)
		full := cfg
		if state.State.Bytes > 1<<30 {
			t.Fatal("测试流容量异常")
		}
		full.MaxBytes = int64(state.State.Bytes) + 1
		_, err = js.UpdateStream(t.Context(), full)
		require.NoError(t, err)
		// 流写满时 core 订阅仍能看到被拒绝的事件，以开启调试的产品的追踪确认事件得到 PubAck。
		e := f.debugMessage("property/post", fmt.Sprintf(`{"id":"trip%d","params":{"power":10}}`, i))
		f.send(t, e, false)
		f.circuit(t, "events", true)
		expired := f.dueTimer(t)
		require.Nil(t, f.find(mq.TraceSubject(part), e.Mid, 1))
		_, err = js.UpdateStream(t.Context(), cfg)
		require.NoError(t, err)
		f.circuit(t, "events", false)
		require.EqualValues(t, 200, f.trace(t, e.Mid).Code)
		f.event(t, mq.EventTypeStatus, expired)
		uplink()
		timer()
	}
	info, err := member.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 20, info.NumPending)
	f.verifyEmptyDLQ(t)
}

func (f *flow) checkUnavailable(t *testing.T) {
	uplink := f.track(t, "processor-uplink", 3)
	for i := range 10 {
		e := f.newMessage("property/post", fmt.Sprintf(`{"id":"origin%d","params":{"power":10}}`, i))
		e.ProductKey = fmt.Sprintf("Product%03d", i)
		e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
		f.productDown.Store(true)
		f.send(t, e, false)
		f.circuit(t, "product", true)
		f.productDown.Store(false)
		f.circuit(t, "product", false)
		f.event(t, mq.EventTypeProp, e.Mid)
		uplink()
	}
	f.verifyEmptyDLQ(t)
}

func (f *flow) checkPool(t *testing.T) {
	uplink, retry := f.track(t, "processor-uplink", 3), f.track(t, "processor-script-p0", 19)
	for i := range 10 {
		e := f.newMessage("model/up_raw", fmt.Sprintf("0xea%d", i))
		f.down.Store(true)
		f.send(t, e, false)
		f.wait(t, mq.ScriptRetrySubject("p0", false), e.Mid, 1)
		f.down.Store(false)
		f.event(t, mq.EventTypeProp, e.Mid)
		uplink()
		retry()
	}
	f.verifyEmptyDLQ(t)
}

func TestCircuitFlow(t *testing.T) {
	f := newFlow(t)
	t.Run("EVENTS写满十次", f.checkFull)
	t.Run("product中断十次", f.checkUnavailable)
	t.Run("脚本池中断十次", f.checkPool)
}
