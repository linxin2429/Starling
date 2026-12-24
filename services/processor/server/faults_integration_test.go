//go:build integration

package server

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func (f *flow) checkModelRecovery(t *testing.T) {
	// 物模型暂时不可用时，先让 command 获得 REPLY，重投后只补入新的 PROPERTY。
	part := mq.Partition(f.device, 2)
	stream := mq.PartitionStreamName(mq.StreamEvents, part)
	verifier, err := f.conn.JetStream().CreateOrUpdateConsumer(t.Context(), stream, jetstream.ConsumerConfig{
		Durable: "pending-events", AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	f.modelDown.Store(true)
	defer f.modelDown.Store(false)
	cmd := idgen.Compact(idgen.New())
	e := f.newMessage("property/get_reply", `{"id":"`+cmd+`","code":200,"data":{"power":55}}`)
	f.send(t, e, false)
	f.circuit(t, "product", true)
	require.Equal(t, cmd, f.event(t, mq.EventTypeReply, e.Mid).GetReply().CommandMid)
	require.Nil(t, f.find(mq.TraceSubject(part), e.Mid, 1))
	f.modelDown.Store(false)
	p := f.event(t, mq.EventTypeProp, idgen.Derive(uuid.MustParse(e.Mid), 1).String())
	require.EqualValues(t, 55, p.GetProperty().Points[0].Value.GetIntValue())
	require.EqualValues(t, 2, f.trace(t, e.Mid).EventCount)
	info, err := verifier.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, info.NumPending)
	f.verifyEmptyDLQ(t)
}

func (f *flow) checkSimulation(t *testing.T) {
	f.checkSimulatedConnection(t)
	f.checkMixedSimulation(t)
	e := f.newMessage("model/up_raw", "reply")
	f.send(t, e, true)
	tr := f.trace(t, e.Mid)
	require.EqualValues(t, 403, tr.Code)
	require.Zero(t, tr.EventCount)
	for range 20 {
		e = f.newMessage("model/up_raw", "too-large")
		f.send(t, e, false)
		tr = f.trace(t, e.Mid)
		require.EqualValues(t, 413, tr.Code)
		require.Zero(t, tr.EventCount)
	}
	require.EqualValues(t, 20, f.tooLargeReplies.Load())
	f.circuit(t, "events", false)
	bad := f.newMessage("property/post", postBody)
	bad.Simulated = true
	f.send(t, bad, false)
	require.EqualValues(t, 403, f.trace(t, bad.Mid).Code)
}

func (f *flow) checkMixedSimulation(t *testing.T) {
	t.Helper()
	e := f.newMessage("model/up_raw", "mixed-debug")
	f.send(t, e, true)
	tr := f.trace(t, e.Mid)
	require.True(t, tr.Simulated)
	require.EqualValues(t, 403, tr.Code)
	require.Equal(t, "simulated_forbidden", tr.Reason)
	require.EqualValues(t, 1, tr.EventCount)
	ev := f.event(t, mq.EventTypeProp, e.Mid)
	require.True(t, ev.Simulated)
	require.Len(t, ev.GetProperty().Points, 1)
	require.EqualValues(t, 8, ev.GetProperty().Points[0].Value.GetIntValue())
	realtime := f.wait(t, mq.RealtimeSubject(f.tenant, mq.EventTypeProp), e.Mid, 1)
	var live eventv1.DeviceEvent
	require.NoError(t, realtime.Unmarshal(&live))
	require.True(t, proto.Equal(ev, &live))
	reply := mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeReply, f.tenant, f.product)
	require.Nil(t, f.find(reply, e.Mid, 1))
	require.Nil(t, f.find(reply, idgen.Derive(uuid.MustParse(e.Mid), 1).String(), 1))
}

func (f *flow) checkSimulatedConnection(t *testing.T) {
	t.Helper()
	count := f.metric("iot_processor_messages_total", "forbidden")
	status := mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeStatus, f.tenant, f.product)
	for _, sim := range []bool{true, false} {
		e := f.newMessage("", "")
		e.Kind, e.Topic, e.Qos = eventv1.UplinkKind_UPLINK_KIND_CONNECT, "", 0
		e.Simulated = !sim
		f.send(t, e, sim)
		count++
		require.Eventually(t, func() bool {
			return f.metric("iot_processor_messages_total", "forbidden") == count
		}, 5*time.Second, 50*time.Millisecond)
		require.Nil(t, f.find(status, e.Mid, 1))
		require.Empty(t, f.cancel)
	}
}

func (f *flow) checkPermanent(t *testing.T) {
	subject := mq.DLQSubject("processor", "processor-uplink")
	for i := range 4 {
		e := f.newMessage("property/post", postBody)
		e.ProductKey = fmt.Sprintf("BadModel%d", i)
		e.ProductId = idgen.Derive(f.product, uint32(i+1)).String()
		e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
		f.send(t, e, false)
		f.wait(t, subject, "", i+1)
		f.circuit(t, "product", false)
	}
	e := f.newMessage("property/post", postBody)
	e.TenantId = idgen.NewString()
	f.send(t, e, false)
	f.wait(t, subject, "", 5)
	e = f.newMessage("property/post", postBody)
	e.ProductId = idgen.NewString()
	f.send(t, e, false)
	f.wait(t, subject, "", 6)
	e = f.newMessage("model/up_raw", "corrupted")
	f.send(t, e, false)
	f.wait(t, subject, "", 7)
	require.Nil(t, f.find(mq.ScriptRetrySubject("p0", false), e.Mid, 1))
	f.sendTo(t, e, mq.ScriptRetrySubject("p0", false))
	f.wait(t, mq.DLQSubject("processor", "processor-script-p0"), "", 1)
	illegal := f.disconnect(0)
	f.sendTo(t, illegal, mq.ScriptRetrySubject("p0", false))
	f.wait(t, mq.DLQSubject("processor", "processor-script-p0"), "", 2)
	require.Empty(t, f.schedule)
	e = f.newMessage("property/post", postBody)
	f.send(t, e, false)
	require.EqualValues(t, 200, f.trace(t, e.Mid).Code)
}

func (f *flow) checkProductFallback(t *testing.T) {
	e := f.newMessage("", "")
	e.ProductKey = "BrokenConfig"
	e.Kind, e.Reason, e.Topic = eventv1.UplinkKind_UPLINK_KIND_DISCONNECT, "node_down", ""
	f.send(t, e, false)
	p := f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE, p.GetConnectivity().State)
	require.WithinDuration(t, e.ReceiveTime.AsTime(), p.EventTime.AsTime(), time.Millisecond)
	f.circuit(t, "product", false)
}

func TestFailureIsolation(t *testing.T) {
	f := newFlow(t)
	t.Run("模型故障先返回指令应答", f.checkModelRecovery)
	t.Run("模拟禁止指令应答与脚本输出放大", f.checkSimulation)
	t.Run("配置损坏直接下线", f.checkProductFallback)
	t.Run("单条损坏不熔断", f.checkPermanent)
}
