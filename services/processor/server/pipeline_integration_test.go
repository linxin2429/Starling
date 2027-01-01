//go:build integration

package server

import (
	"context"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/conf"
)

type traffic struct {
	mu       sync.Mutex
	messages []*mq.Message
}

func (b *traffic) accept(_ context.Context, m *mq.Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.messages = append(b.messages, m)
}

// traced 返回一条追踪消息中指定 mid 的记录，其他类型的消息返回 nil。
func traced(m *mq.Message, mid string) *eventv1.MessageTrace {
	var batch eventv1.MessageTraceBatch
	if m.Type() != mq.CETypeMessageTraced || m.Unmarshal(&batch) != nil {
		return nil
	}
	for _, tr := range batch.Traces {
		if tr.Mid == mid {
			return tr
		}
	}
	return nil
}

// find 返回第 n 条符合的消息。追踪按其中的 mid 查找，其余按 ce-id 查找。
func (b *traffic) find(subject, id string, n int) *mq.Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, m := range b.messages {
		if m.Subject == subject && (id == "" || id == m.ID() || traced(m, id) != nil) {
			n--
			if n <= 0 {
				return m
			}
		}
	}
	return nil
}

func (b *traffic) wait(t *testing.T, subject, id string, n int) *mq.Message {
	t.Helper()
	var found *mq.Message
	require.Eventually(t, func() bool {
		found = b.find(subject, id, n)
		return found != nil
	}, 15*time.Second, 25*time.Millisecond, "未观察到第 %d 条 %s（%s）", n, subject, id)
	return found
}

type flow struct {
	*peers
	traffic
	device uuid.UUID
	pub    *mq.Publisher
	api    processorv1.ProcessorScriptCircuitServiceClient
	signer *authn.PrincipalTokenIssuer
	conn   *mq.Conn
	store  *redis.Client
	h      *Handle
	config *conf.Config
	stop   func()
}

func newFlow(t *testing.T) *flow {
	t.Helper()
	return startFlow(t, nil)
}

// startFlow 在消费者创建之前允许测试设定脚本池、缩减流容量或选择是否订阅 core 事件。
func startFlow(t *testing.T, prepare func(*flow) bool) *flow {
	t.Helper()
	valkey, err := url.Parse(mqtest.StartValkey(t))
	require.NoError(t, err)
	c, signer := nodeConfig(t, mqtest.StartNATS(t), "")
	c.Cache.Addrs = []string{valkey.Host}
	c.Breaker.Pool.Failures = 1
	c.Breaker.Pool.ProbeInterval = time.Second
	c.Breaker.Pool.MaxProbeInterval = time.Second
	c.Breaker.Stream.MaxProbeInterval = time.Second
	c.Breaker.Product.MaxProbeInterval = time.Second
	c.Breaker.Pool.CloseSuccesses = 1
	c.Breaker.Stream.ProbeInterval = time.Second
	c.Breaker.Stream.CloseSuccesses = 1
	c.Breaker.Product.Failures = 1
	c.Breaker.Product.ProbeInterval = time.Second
	c.Breaker.Product.CloseSuccesses = 1
	f := &flow{
		peers: startPeers(t, c), device: idgen.New(), signer: signer,
		store: redis.NewClient(&redis.Options{Addr: valkey.Host}), config: c,
	}
	t.Cleanup(func() { require.NoError(t, f.store.Close()) })
	f.conn = prepareBus(t, c)
	f.pub = mq.NewPublisher(f.conn, mq.PublisherOptions{Service: "connector"})
	subjects := []string{"iot.down.>", "iot.trace.>", "rt.>", "iot.scriptretry.>", "dlq.processor.>", "audit.processor.>"}
	if prepare == nil || prepare(f) {
		subjects = append(subjects, "iot.evt.>")
	}
	for _, subj := range subjects {
		_, err = f.conn.Subscribe(t.Context(), subj, mq.SubscribeOptions{}, f.accept)
		require.NoError(t, err)
	}
	require.NoError(t, f.conn.Flush(t.Context()))
	f.h, f.stop = runManagedNode(t, c)
	client := grpcx.DefaultClientConfig(f.h.GRPCAddr())
	client.MaxAttempts = 1
	cc, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	f.api = processorv1.NewProcessorScriptCircuitServiceClient(cc)
	return f
}

func (f *flow) newMessage(path, body string) *eventv1.UplinkEnvelope {
	return &eventv1.UplinkEnvelope{
		Mid: idgen.NewString(), Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, TenantId: f.tenant.String(),
		ProductId: f.product.String(), DeviceId: f.device.String(), ProductKey: "Product1", DeviceName: "meter1", Epoch: 8,
		Topic: "/sys/Product1/meter1/thing/" + path, Payload: []byte(body), Qos: 1,
		ReceiveTime: timestamppb.Now(), Node: "connector-1", ConnectionId: "client#8", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
	}
}

// debugMessage 属于开启调试的产品，用来核对成功报文的追踪。
func (f *flow) debugMessage(path, body string) *eventv1.UplinkEnvelope {
	e := f.newMessage(path, body)
	e.ProductKey = debugKey
	e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
	return e
}

func (f *flow) send(t *testing.T, m *eventv1.UplinkEnvelope, sim bool) {
	t.Helper()
	subj := mq.UplinkSubject(mq.Partition(f.device, 2))
	if sim {
		subj = mq.UplinkSimSubject(mq.Partition(f.device, 2))
	}
	f.sendTo(t, m, subj)
}

func (f *flow) sendTo(t *testing.T, m *eventv1.UplinkEnvelope, subj string) {
	t.Helper()
	f.sendAs(t, m, subj, f.tenant)
}

func (f *flow) sendAs(t *testing.T, m *eventv1.UplinkEnvelope, subj string, tenant uuid.UUID) {
	t.Helper()
	id, err := uuid.Parse(m.Mid)
	require.NoError(t, err)
	_, err = f.pub.Publish(t.Context(), mq.Event{
		ID: id, Tenant: tenant, Type: mq.CETypeUplinkReceived, Time: m.ReceiveTime.AsTime(), Payload: m, Subject: subj,
	})
	require.NoError(t, err)
}

func (f *flow) trace(t *testing.T, mid string) *eventv1.MessageTrace {
	t.Helper()
	tr := traced(f.wait(t, mq.TraceSubject(mq.Partition(f.device, 2)), mid, 1), mid)
	require.NotNil(t, tr)
	return tr
}

// untraced 断言已处理的报文没有进入 TRACE。上行确认时，所在批次的追踪已经交给 processor 的连接，
// 因此先等已发送的上行全部确认，再以一条被拒绝的报文作为屏障：它的追踪到达时，更早的追踪都已到达。
func (f *flow) untraced(t *testing.T, mid string) {
	t.Helper()
	part := mq.Partition(f.device, 2)
	name := mq.PartitionStreamName(mq.StreamUplink, part)
	stream, err := f.conn.JetStream().Stream(t.Context(), name)
	require.NoError(t, err)
	last := stream.CachedInfo().State.LastSeq
	require.Eventually(t, func() bool {
		n, err := f.conn.ConsumerAckFloor(t.Context(), name, "processor-uplink")
		return err == nil && n >= last
	}, 10*time.Second, 25*time.Millisecond, "上行没有全部确认")
	barrier := f.newMessage("property/set", "{}")
	f.send(t, barrier, false)
	require.EqualValues(t, 403, f.trace(t, barrier.Mid).Code)
	require.Nil(t, f.find(mq.TraceSubject(part), mid, 1), "成功的报文不应留下追踪")
}

func (f *flow) event(t *testing.T, kind, id string) *eventv1.DeviceEvent {
	t.Helper()
	m := f.wait(t, mq.EventSubject(mq.Partition(f.device, 2), kind, f.tenant, f.product), id, 1)
	var ev eventv1.DeviceEvent
	require.NoError(t, m.Unmarshal(&ev))
	require.Equal(t, f.tenant, m.Tenant())
	require.Equal(t, f.device.String(), ev.DeviceId)
	return &ev
}

func (f *flow) downlink(t *testing.T, n int) *eventv1.DownlinkMessage {
	t.Helper()
	m := f.wait(t, mq.DownSubject("connector-1"), "", n)
	var reply eventv1.DownlinkMessage
	require.NoError(t, m.Unmarshal(&reply))
	require.Equal(t, eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY, reply.Kind)
	require.Equal(t, "client#8", reply.ConnectionId)
	require.Zero(t, reply.Qos)
	require.WithinDuration(t, m.Time().Add(10*time.Second), reply.ExpireTime.AsTime(), time.Second)
	return &reply
}

const postBody = `{"id":"7","params":{"power":42}}`

func (f *flow) checkProperty(t *testing.T) {
	e := f.newMessage("property/post", postBody)
	f.send(t, e, false)
	ev := f.event(t, mq.EventTypeProp, e.Mid)
	require.Len(t, ev.GetProperty().Points, 1)
	require.EqualValues(t, 42, ev.GetProperty().Points[0].Value.GetIntValue())
	realtime := f.wait(t, mq.RealtimeSubject(f.tenant, mq.EventTypeProp), e.Mid, 1)
	b, err := proto.Marshal(ev)
	require.NoError(t, err)
	require.Equal(t, b, realtime.Data)
	ack := f.downlink(t, 1)
	require.Equal(t, e.Topic+"_reply", ack.Topic)
	require.JSONEq(t, `{"id":"7","code":200,"msg":"success","data":{}}`, string(ack.Payload))
	f.untraced(t, e.Mid)

	dup := f.newMessage("property/post", postBody)
	f.send(t, dup, false)
	tr := f.trace(t, dup.Mid)
	require.EqualValues(t, 200, tr.Code)
	require.True(t, tr.Duplicate)
	require.Zero(t, tr.EventCount)
	require.Empty(t, tr.Payload)
	require.Equal(t, ack.Payload, f.downlink(t, 2).Payload)
	require.Nil(t, f.find(mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeProp, f.tenant, f.product), dup.Mid, 1))

	f.sendTo(t, e, mq.ScriptRetrySubject("old", false))
	require.Equal(t, ack.Payload, f.downlink(t, 3).Payload)
	require.Nil(t, f.find(mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeProp, f.tenant, f.product), e.Mid, 2))
}

func (f *flow) checkDebug(t *testing.T) {
	e := f.debugMessage("property/post", `{"id":"debug","params":{"power":42}}`)
	f.send(t, e, false)
	f.event(t, mq.EventTypeProp, e.Mid)
	tr := f.trace(t, e.Mid)
	require.EqualValues(t, 200, tr.Code)
	require.EqualValues(t, 1, tr.EventCount)
	require.False(t, tr.Duplicate)
	require.Equal(t, e.Payload, tr.Payload)
}

func (f *flow) checkOther(t *testing.T) {
	sim := f.newMessage("property/post", postBody)
	f.send(t, sim, true)
	require.True(t, f.event(t, mq.EventTypeProp, sim.Mid).Simulated)
	require.True(t, f.trace(t, sim.Mid).Simulated)
	command := idgen.New()
	body := `{"id":"` + idgen.Compact(command) + `","code":200,"data":{"power":7}}`
	bad := f.newMessage("property/get_reply", body)
	f.send(t, bad, true)
	require.EqualValues(t, 403, f.trace(t, bad.Mid).Code)
	ok := f.newMessage("property/get_reply", body)
	f.send(t, ok, false)
	require.Equal(t, idgen.Compact(command), f.event(t, mq.EventTypeReply, ok.Mid).GetReply().CommandMid)
	p := f.event(t, mq.EventTypeProp, idgen.Derive(uuid.MustParse(ok.Mid), 1).String())
	require.EqualValues(t, 7, p.GetProperty().Points[0].Value.GetIntValue())

	raw := f.newMessage("", "msg")
	raw.Topic = "/Product1/meter1/user/temp"
	f.send(t, raw, false)
	require.JSONEq(t, `{"converted":true}`, f.event(t, mq.EventTypeRaw, raw.Mid).GetRaw().ContentJson)
}

func (f *flow) fire(t *testing.T, e *eventv1.UplinkEnvelope, bad bool) {
	t.Helper()
	f.send(t, e, false)
	f.deliverTimer(t, e, bad)
}

func (f *flow) deliverTimer(t *testing.T, e *eventv1.UplinkEnvelope, bad bool) {
	t.Helper()
	select {
	case task := <-f.schedule:
		require.Equal(t, e.Epoch, task.Version)
		require.Equal(t, e.DeviceId, task.Key)
		b, err := proto.Marshal(e)
		require.NoError(t, err)
		require.Equal(t, b, task.Payload)
		fireID := idgen.New()
		timer := &eventv1.TimerFired{
			FireId: fireID.String(), TenantId: e.TenantId, Owner: "processor", Kind: "debounce", Key: e.DeviceId,
			Version: task.Version, FireTime: task.FireTime, ScheduleTime: e.ReceiveTime, Payload: task.Payload,
		}
		if bad {
			timer.Version++
		}
		ack, err := f.pub.Publish(t.Context(), mq.Event{
			Type: mq.CETypeTimerFired, ID: fireID, Tenant: f.tenant, Time: timer.FireTime.AsTime(), Payload: timer,
			Subject: mq.TimerSubject("processor", "debounce"),
		})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			n, err := f.conn.ConsumerAckFloor(t.Context(), mq.StreamTimers, "processor-timer")
			return err == nil && n >= ack.Sequence
		}, 10*time.Second, 50*time.Millisecond)
	case <-time.After(8 * time.Second):
		t.Fatal("等待离线登记超时")
	}
}

func (f *flow) checkStatus(t *testing.T) {
	e := f.newMessage("", "")
	e.Kind, e.Topic = eventv1.UplinkKind_UPLINK_KIND_CONNECT, ""
	f.send(t, e, false)
	ev := f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, ev.GetConnectivity().State)
	select {
	case ref := <-f.cancel:
		require.Equal(t, e.Epoch-1, ref.GetMaxVersion())
		require.Equal(t, f.device.String(), ref.Key)
	case <-time.After(8 * time.Second):
		t.Fatal("等待上线取消超时")
	}
	e.Kind, e.Reason, e.Mid = eventv1.UplinkKind_UPLINK_KIND_DISCONNECT, "node_down", idgen.NewString()
	f.fire(t, e, false)
	ev = f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE, ev.GetConnectivity().State)
	require.True(t, proto.Equal(e.ReceiveTime, ev.EventTime))

	val := session.Encode(session.Session{
		TenantID: f.tenant, ProductID: f.product, DeviceID: f.device, Epoch: e.Epoch + 1,
		ConnectTime: e.ReceiveTime.AsTime(), Node: "connector-2", Revision: 1, MQTTVersion: "5",
		ConnectionID: e.ProductKey + "." + e.DeviceName + "#" + strconv.FormatInt(e.Epoch+1, 10),
	})
	require.NoError(t, f.store.HSet(t.Context(), session.Key(e.ProductKey, e.DeviceName), val).Err())
	f.lease(t, "connector-2", time.Minute)
	e.Mid = idgen.NewString()
	f.fire(t, e, false)
	subject := mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeStatus, f.tenant, f.product)
	require.Nil(t, f.find(subject, e.Mid, 1))

	e.Mid = idgen.NewString()
	f.fire(t, e, true)
	f.wait(t, mq.DLQSubject("processor", "processor-timer"), "", 1)
}

func (f *flow) checkRetry(t *testing.T) {
	n := 1
	for f.find(mq.DownSubject("connector-1"), "", n) != nil {
		n++
	}
	e := f.debugMessage("model/up_raw", "0xf1") // 核对转存时没有追踪，由补处理的那一次产生
	f.down.Store(true)
	defer f.down.Store(false)
	f.send(t, e, false)
	m := f.wait(t, mq.ScriptRetrySubject("p0", false), e.Mid, 1)
	b, err := proto.Marshal(e)
	require.NoError(t, err)
	require.Equal(t, b, m.Data)
	require.Equal(t, f.tenant, m.Tenant())
	require.Nil(t, f.find(mq.TraceSubject(mq.Partition(f.device, 2)), e.Mid, 1))
	f.down.Store(false)
	tr := f.trace(t, e.Mid)
	require.EqualValues(t, 200, tr.Code)
	require.EqualValues(t, 1, tr.EventCount)
	require.Equal(t, "binary-ack", string(f.downlink(t, n).Payload))
	f.event(t, mq.EventTypeProp, e.Mid)
}

func (f *flow) auth(t *testing.T, admin bool) context.Context {
	t.Helper()
	token, _, err := f.signer.Issue(&principal.Principal{
		ID: idgen.NewString(), TenantID: f.tenant.String(), Type: principal.TypeUser, PlatformAdmin: admin,
	})
	require.NoError(t, err)
	return principal.WithToken(t.Context(), token)
}

func (f *flow) checkAuth(t *testing.T) {
	name := "products/" + f.product.String() + "/processorScriptCircuit"
	get := &processorv1.GetProcessorScriptCircuitRequest{Name: name}
	_, err := f.api.GetProcessorScriptCircuit(t.Context(), get)
	require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), "%v", err)
	_, err = f.api.GetProcessorScriptCircuit(f.auth(t, false), get)
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "%v", err)
	ctx := f.auth(t, true)
	res, err := f.api.OpenProcessorScriptCircuit(ctx, &processorv1.OpenProcessorScriptCircuitRequest{
		Name: name, ScriptVersion: 3, RequestId: idgen.NewString(),
	})
	require.NoError(t, err)
	require.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_OPEN, res.Action)
	actual, err := f.api.GetProcessorScriptCircuit(ctx, get)
	require.NoError(t, err)
	require.True(t, proto.Equal(actual, res))
	require.Eventually(t, func() bool {
		return f.metric("iot_processor_script_overrides", "") == 1
	}, 10*time.Second, 50*time.Millisecond)
	held := f.newMessage("model/up_raw", "manually-opened")
	f.send(t, held, false)
	tr := f.trace(t, held.Mid)
	require.EqualValues(t, 6801, tr.Code)
	require.Equal(t, "script_circuit_open", tr.Reason)
	require.Zero(t, tr.EventCount)
	res, err = f.api.ResetProcessorScriptCircuit(ctx, &processorv1.ResetProcessorScriptCircuitRequest{
		Name: name, ScriptVersion: 3, RequestId: idgen.NewString(),
	})
	require.NoError(t, err)
	require.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_RESET, res.Action)
	require.Eventually(t, func() bool {
		return f.metric("iot_processor_script_overrides", "") == 0
	}, 10*time.Second, 50*time.Millisecond)
	resumed := f.newMessage("model/up_raw", "manually-reset")
	f.send(t, resumed, false)
	f.event(t, mq.EventTypeProp, resumed.Mid)
}

func TestProcessorFlow(t *testing.T) {
	f := newFlow(t)
	t.Run("属性去重与原连接应答", f.checkProperty)
	t.Run("产品开启调试时记录成功报文", f.checkDebug)
	t.Run("模拟与应答及脚本转换", f.checkOther)
	t.Run("防抖与会话核对", f.checkStatus)
	t.Run("脚本池隔离与重投", f.checkRetry)
	t.Run("三个管理方法的权限矩阵", f.checkAccess)
	t.Run("管理端身份", f.checkAuth)
}
