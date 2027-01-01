//go:build integration

package server

import (
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func (f *flow) disconnect(age time.Duration) *eventv1.UplinkEnvelope {
	e := f.newMessage("", "")
	e.Kind, e.Reason, e.Topic = eventv1.UplinkKind_UPLINK_KIND_DISCONNECT, "node_down", ""
	e.Qos, e.ReceiveTime = 0, timestamppb.New(time.Now().Add(-age))
	return e
}

func (f *flow) reconnect(t *testing.T, e *eventv1.UplinkEnvelope, id uuid.UUID, delay time.Duration) {
	t.Helper()
	s := session.Session{
		TenantID: f.tenant, ProductID: f.product, DeviceID: id, Epoch: e.Epoch + 1,
		ConnectTime: e.ReceiveTime.AsTime().Add(delay), Node: "connector-2",
		ConnectionID: e.ProductKey + "." + e.DeviceName + "#" + strconv.FormatInt(e.Epoch+1, 10),
		Revision:     1, MQTTVersion: "5",
	}
	require.NoError(t, f.store.HSet(t.Context(), session.Key(e.ProductKey, e.DeviceName), session.Encode(s)).Err())
	f.lease(t, s.Node, time.Minute)
}

// lease 设置节点索引中的租约到期时间，负值表示已过期。
func (f *flow) lease(t *testing.T, node string, left time.Duration) {
	t.Helper()
	expiry := float64(time.Now().Add(left).UnixMilli())
	require.NoError(t, f.store.ZAdd(t.Context(), session.NodeIndexKey(), redis.Z{Member: node, Score: expiry}).Err())
}

// checkDeadNode 复现回收之后才生效的登记。条目指向已宕机的节点，回收者不会再为它补发离线。
func (f *flow) checkDeadNode(t *testing.T) {
	e := f.disconnect(0)
	f.reconnect(t, e, f.device, time.Second)
	f.lease(t, "connector-2", -time.Second)
	f.fire(t, e, false)
	ev := f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE, ev.GetConnectivity().State)
	require.Equal(t, e.Epoch, ev.GetConnectivity().GetEpoch())
	require.Zero(t, f.metric("iot_processor_debounce_degraded_total", "session_read"))
}

func (f *flow) checkSessionOwner(t *testing.T) {
	subject := mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeStatus, f.tenant, f.product)
	for _, tc := range []struct {
		name       string
		id         uuid.UUID
		age, delay time.Duration
	}{
		{"积压消息在防抖后重连", f.device, 20 * time.Second, 10 * time.Second},
		{"积压消息在防抖内重连", f.device, 20 * time.Second, 3 * time.Second},
		{"同名重建", idgen.New(), 0, time.Second},
		{"到期未投递时重连", f.device, 0, 7 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := f.disconnect(tc.age)
			f.reconnect(t, e, tc.id, tc.delay)
			if tc.age > 0 {
				f.send(t, e, false)
			} else {
				f.fire(t, e, false)
			}
			if tc.id == f.device && tc.delay <= 6*time.Second {
				require.Eventually(t, func() bool {
					return f.metric("iot_processor_debounce_total", "reconnected") == 1
				}, 5*time.Second, 25*time.Millisecond)
				require.Nil(t, f.find(subject, e.Mid, 1))
				return
			}
			ev := f.event(t, mq.EventTypeStatus, e.Mid)
			require.Equal(t, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE, ev.GetConnectivity().State)
			require.Equal(t, e.Epoch, ev.GetConnectivity().GetEpoch())
			require.Equal(t, e.ReceiveTime.AsTime(), ev.EventTime.AsTime())
		})
	}
}

func (f *flow) checkSchedulerFaults(t *testing.T) {
	js := f.conn.JetStream()
	part := mq.Partition(f.device, 2)
	stream := mq.PartitionStreamName(mq.StreamEvents, part)
	verifier, err := js.CreateOrUpdateConsumer(t.Context(), stream, jetstream.ConsumerConfig{
		Durable: "verify-timer", AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverNewPolicy,
	})
	require.NoError(t, err)
	e := f.disconnect(0)
	require.NoError(t, f.store.Del(t.Context(), session.Key(e.ProductKey, e.DeviceName)).Err())
	f.quota.Store(true)
	f.send(t, e, false)
	f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, float64(1), f.metric("iot_processor_debounce_degraded_total", "quota"))
	f.quota.Store(false)

	// 登记已成功但客户端没有得到响应。降级和到期的两次发布使用同一个 mid，JetStream 只留下一份。
	e = f.disconnect(0)
	f.timerTimeout.Store(true)
	f.send(t, e, false)
	f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, float64(1), f.metric("iot_processor_debounce_degraded_total", "scheduler"))
	f.deliverTimer(t, e, false)
	f.timerTimeout.Store(false)
	subject := mq.EventSubject(part, mq.EventTypeStatus, f.tenant, f.product)
	one, two := f.wait(t, subject, e.Mid, 1), f.wait(t, subject, e.Mid, 2)
	require.Equal(t, one.Data, two.Data)
	mqtest.WaitPending(t, verifier, 2)
}

func (f *flow) checkInternalFailure(t *testing.T) {
	ok := f.newMessage("property/post", postBody)
	f.send(t, ok, false)
	f.event(t, mq.EventTypeProp, ok.Mid)
	e := f.disconnect(0)
	e.ProductKey = "InternalConfig"
	f.send(t, e, false)
	f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, float64(1), f.metric("iot_processor_debounce_degraded_total", "product_config"))
	// 最近失败的产品持续报错，最近成功的同类产品仍可用，应据此结束暂停。
	f.circuit(t, "product", true)
	f.circuit(t, "product", false)
}

func TestDebounceFaults(t *testing.T) {
	f := newFlow(t)
	t.Run("重连时刻和会话归属", f.checkSessionOwner)
	t.Run("会话所在节点已宕机", f.checkDeadNode)
	t.Run("配额超限和登记超时", f.checkSchedulerFaults)
	t.Run("配置不可用防抖降级", f.checkInternalFailure)
	f.verifyEmptyDLQ(t)
}
