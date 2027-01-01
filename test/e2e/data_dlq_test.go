//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	device "github.com/linxin2429/Starling/sdk/device-go"
	"github.com/linxin2429/Starling/test/internal/p3check"
)

const (
	dlqWriter = "data-writer-tdengine"
	dlqSource = "dlqConsumers/data." + dlqWriter
)

// TestDataDLQOverGateway 在独立验收项目内核对合法属性重放、截断事件拒绝、跨租户权限和原租户审计。
func TestDataDLQOverGateway(t *testing.T) {
	target := dlqTarget(t)
	g := newGateway(t)
	tn, owner := g.tenantAdmin(t)
	admin := g.padm(t)
	asTenant := gwWith(admin, map[string]string{"X-Tenant-Id": tn.id})
	valid := g.replayPropertyDLQ(t, tn, owner, admin, func(msg *datav1.DlqMessage) {
		path := "/api/v1/" + msg.GetName()
		var replay datav1.ReplayDlqMessageResponse
		g.call(t, http.MethodPost, path+":replay", &datav1.ReplayDlqMessageRequest{}, admin).decode(t, &replay)
		require.EqualValues(t, 1, replay.GetReplayCount())
		require.False(t, replay.GetDuplicate())
	})
	bad := g.invalidEventDLQ(t, tn, owner, admin, target)
	for _, entry := range []struct {
		action string
		item   *datav1.DlqMessage
	}{
		{"viewed", valid}, {"replay_requested", valid}, {"discard_requested", bad},
	} {
		filter := fmt.Sprintf("source = %q AND action = %q AND resource_name = %q", "data", entry.action, entry.item.GetName())
		// tenant_admin 不含审计查看权限，平台管理员代租户读取原记录。
		logs := g.waitAuditLogs(t, asTenant, filter, "死信操作审计应归属原租户")
		record := logs[0]
		require.Equal(t, tn.name, record.GetTenant())
		require.Empty(t, record.GetSourceAuditLog())
		require.Equal(t, g.admin, record.GetActorId())
		require.Equal(t, iamv1.AuditLog_RESULT_SUCCEEDED, record.GetResult())
		require.Equal(t, entry.item.GetMid(), record.GetNewValue().GetFields()["mid"].GetStringValue())
	}
}

func dlqTarget(t *testing.T) string {
	t.Helper()
	e := requireEnv(t, "HOST", "NATS_PORT")
	id, err := p3check.DLQTarget(t.Context(), os.Getenv("COMPOSE_PROJECT_NAME"), e["HOST"], e["NATS_PORT"])
	require.NoError(t, err)
	return id
}

func (g *gateway) invalidEventDLQ(t *testing.T, tn e2eTenant, owner tenantAPI, admin map[string]string, target string) *datav1.DlqMessage {
	t.Helper()
	event, ack := publishInvalidEvent(t, uuid.MustParse(tn.id), target)
	mid := event.ID.String()
	t.Cleanup(func() {
		if t.Failed() {
			g.cleanupDLQ(t, admin, mid)
			g.cleanupConsumerDLQ(t, admin, dlqRule, mid)
		}
	})
	first := g.awaitDLQ(t, admin, mid)
	require.Equal(t, dlqSource, first.GetConsumer())
	require.Equal(t, tn.name, first.GetTenant())
	require.Equal(t, event.Type, first.GetEventType())
	require.Equal(t, event.Subject, first.GetSubject())
	require.Equal(t, fmt.Sprintf("%s/%d", ack.Stream, ack.Sequence), first.GetOrigin())
	require.Contains(t, first.GetReason(), "permanent")
	require.False(t, first.GetReplayable())
	require.Zero(t, first.GetReplayCount())
	require.Empty(t, first.GetPayload())
	require.Empty(t, first.GetPayloadJson())
	path := "/api/v1/" + first.GetName()
	denied := owner.call(t, http.MethodGet, path, nil)
	require.Equal(t, http.StatusForbidden, denied.status, denied.body.Reason)
	asTenant := gwWith(admin, map[string]string{"X-Tenant-Id": tn.id})
	delegated := g.call(t, http.MethodGet, path, nil, asTenant)
	require.Equal(t, http.StatusForbidden, delegated.status, delegated.body.Reason)
	var detail datav1.DlqMessage
	g.call(t, http.MethodGet, path, nil, admin).decodePrivate(t, &detail)
	require.Empty(t, detail.GetPayload())
	require.Empty(t, detail.GetPayloadJson())
	require.EqualValues(t, len(event.Data), detail.GetPayloadSizeBytes())
	g.rejectRuleReplay(t, admin, first)
	g.rejectReplay(t, admin, first)
	return first
}

// 普通属性上报可走遥测日志。读取属性的 get_reply 始终经 UPLINK 生成可在 EVENTS 上重放的属性事件。
func (s *sdkTestProduct) fetchDLQProperties(t *testing.T, sensor *devicev1.Device, cfg device.Config, marker string) {
	t.Helper()
	client, err := device.New(cfg)
	require.NoError(t, err)
	require.NoError(t, client.HandlePropertyGet(func(context.Context, []string) (map[string]any, error) {
		return map[string]any{"temp": 7.0, "label": marker}, nil
	}))
	sdkRun(t, client)
	s.state(t, sensor, devicev1.Device_STATE_ONLINE)
	get := s.call(t, sensor, "fetchProperties", &commandv1.FetchDevicePropertiesRequest{
		PropertyIds: []string{"temp", "label"}, RequestId: idgen.NewString(),
	})
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, get.GetState())
	require.EqualValues(t, http.StatusOK, get.GetReplyCode())
	require.Equal(t, marker, get.GetOutput().GetStructValue().GetFields()["label"].GetStringValue())
}

// 用新设备的真实属性事件生成死信夹具，保留原物理位置与正文。只操作自建临时消费者，业务订阅照常处理原消息。
func (g *gateway) replayPropertyDLQ(
	t *testing.T, tn e2eTenant, owner tenantAPI, admin map[string]string, launch func(*datav1.DlqMessage),
) *datav1.DlqMessage {
	t.Helper()
	product := p3Product(t, owner, false)
	sensor, cfg := product.device(t, "dlq-sensor")
	did := p3ID(t, sensor.GetName())
	pid := p3ID(t, product.product.GetName())
	partition := mq.Partition(uuid.MustParse(did), mq.DefaultPartitions)
	stream := mq.PartitionStreamName(mq.StreamEvents, partition)
	subject := mq.EventSubject(partition, mq.EventTypeProp, uuid.MustParse(tn.id), uuid.MustParse(pid))
	bus := dataBus(t)
	watch := watchDeviceEvents(t, bus, stream, subject)
	marker := "private-" + idgen.NewString()
	product.fetchDLQProperties(t, sensor, cfg, marker)
	original, err := watch.Next(jetstream.FetchContext(probeCtx(t)))
	require.NoError(t, err)
	meta, err := original.Metadata()
	require.NoError(t, err)
	require.Equal(t, stream, meta.Stream)
	require.Equal(t, subject, original.Subject())
	var event eventv1.DeviceEvent
	require.NoError(t, proto.Unmarshal(original.Data(), &event))
	require.Contains(t, string(original.Data()), marker)
	require.Equal(t, did, event.GetDeviceId())
	require.Equal(t, pid, event.GetProductId())
	require.Equal(t, tn.id, event.GetTenantId())
	require.NotEmpty(t, event.GetProperty().GetSourceEpoch())
	require.NotNil(t, event.GetProperty().SourcePartition)
	require.Positive(t, event.GetProperty().GetSourceSeq())
	require.Equal(t, mq.CETypePropertyReported, original.Headers().Get(mq.HeaderType))
	require.Equal(t, mq.SourceOf("processor"), original.Headers().Get(mq.HeaderSource))
	require.Empty(t, original.Headers().Get(mq.HeaderReplay))
	mid := event.GetMid()
	require.Equal(t, mid, original.Headers().Get(mq.HeaderID))
	require.Equal(t, mid, original.Headers().Get(mq.HeaderMsgID))
	require.NoError(t, original.DoubleAck(probeCtx(t)))
	t.Cleanup(func() {
		if t.Failed() {
			g.cleanupDLQ(t, admin, mid)
		}
	})
	propertyDLQ(t, bus, original, meta)
	first := g.awaitDLQ(t, admin, mid)
	require.Equal(t, dlqSource, first.GetConsumer())
	require.Equal(t, tn.name, first.GetTenant())
	require.Equal(t, subject, first.GetSubject())
	require.Equal(t, fmt.Sprintf("%s/%d", stream, meta.Sequence.Stream), first.GetOrigin())
	require.Equal(t, mq.CETypePropertyReported, first.GetEventType())
	require.True(t, first.GetReplayable())
	require.Zero(t, first.GetReplayCount())
	require.Empty(t, first.GetPayload())
	require.Empty(t, first.GetPayloadJson())

	var consumers datav1.ListDlqConsumersResponse
	g.call(t, http.MethodGet, "/api/v1/dlqConsumers", nil, admin).decode(t, &consumers)
	require.True(t, slices.ContainsFunc(consumers.GetDlqConsumers(), func(c *datav1.DlqConsumer) bool {
		return c.GetName() == dlqSource && c.GetMessageCount() > 0 && c.GetReplayable()
	}))

	path := "/api/v1/" + first.GetName()
	var detail datav1.DlqMessage
	g.call(t, http.MethodGet, path, nil, admin).decodePrivate(t, &detail)
	require.Empty(t, detail.GetPayload())
	require.Contains(t, detail.GetPayloadJson(), did)
	require.NotContains(t, detail.GetPayloadJson(), marker)
	require.NotContains(t, detail.GetPayloadJson(), "label")
	require.EqualValues(t, len(original.Data()), detail.GetPayloadSizeBytes())
	launch(first)
	replayed, err := watch.Next(jetstream.FetchContext(probeCtx(t)))
	require.NoError(t, err)
	require.Equal(t, subject, replayed.Subject())
	require.Equal(t, original.Data(), replayed.Data())
	require.Equal(t, mid, replayed.Headers().Get(mq.HeaderID))
	require.Equal(t, mid+"-r1", replayed.Headers().Get(mq.HeaderMsgID))
	require.Equal(t, "1", replayed.Headers().Get(mq.HeaderReplay))
	require.Empty(t, replayed.Headers().Get(mq.HeaderDLQSubject))
	require.NoError(t, replayed.DoubleAck(probeCtx(t)))
	g.requireDLQGone(t, admin, path)
	return first
}

func propertyDLQ(t *testing.T, bus *mq.Conn, original jetstream.Msg, meta *jetstream.MsgMetadata) {
	t.Helper()
	seq := strconv.FormatUint(meta.Sequence.Stream, 10)
	h := make(nats.Header)
	for _, key := range []string{
		mq.HeaderID, mq.HeaderTime, mq.HeaderType, mq.HeaderTenant, mq.HeaderSpecVersion,
		mq.HeaderContentType, mq.HeaderSource, mq.HeaderTraceparent, mq.HeaderTracestate,
	} {
		if value := original.Headers().Get(key); value != "" {
			h.Set(key, value)
		}
	}
	h.Set(mq.HeaderMsgID, "dlq-"+meta.Stream+"-"+seq+"-"+dlqWriter)
	h.Set(jetstream.ExpectedStreamHeader, mq.StreamDLQ)
	h.Set(mq.HeaderDLQStream, meta.Stream)
	h.Set(mq.HeaderDLQSubject, original.Subject())
	h.Set(mq.HeaderDLQSequence, seq)
	h.Set(mq.HeaderDLQDelivered, strconv.FormatUint(meta.NumDelivered, 10))
	h.Set(mq.HeaderDLQConsumer, dlqWriter)
	h.Set(mq.HeaderDLQReason, mq.DLQReasonPermanent+":E2E_VERIFIED_PROPERTY")
	h.Set(mq.HeaderDLQTime, clock.Real().Now().UTC().Format(mq.TimeLayout))
	ack, err := bus.JetStream().PublishMsg(probeCtx(t), &nats.Msg{
		Subject: mq.DLQSubject("data", dlqWriter), Header: h, Data: original.Data(),
	})
	require.NoError(t, err)
	require.Equal(t, mq.StreamDLQ, ack.Stream)
	require.False(t, ack.Duplicate)
}

func (g *gateway) requireDLQGone(t *testing.T, admin map[string]string, path string) {
	t.Helper()
	r := g.call(t, http.MethodGet, path, nil, admin)
	require.Equal(t, http.StatusNotFound, r.status, r.raw)
	require.Equal(t, "DLQ_MESSAGE_NOT_FOUND", r.body.Reason)
}

func dataBus(t *testing.T, opts ...mq.Option) *mq.Conn {
	t.Helper()
	e := requireEnv(t, "HOST", "NATS_PORT", "NATS_USER", "NATS_PASSWORD")
	cfg := mq.DefaultConfig()
	cfg.Name = "iot-e2e-data-dlq"
	cfg.Servers = []string{"nats://" + net.JoinHostPort(e["HOST"], e["NATS_PORT"])}
	cfg.User, cfg.Password = e["NATS_USER"], e["NATS_PASSWORD"]
	ctx := probeCtx(t)
	c, err := mq.Connect(ctx, cfg, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close(context.WithoutCancel(ctx))) })
	return c
}

// 合法信封携带截断的 protobuf。只发 event，P3 的规则消费者也会接收，需分别核对并排空死信。
func publishInvalidEvent(t *testing.T, tenant uuid.UUID, target string) (mq.Event, mq.PubAck) {
	t.Helper()
	// 验证后若断连，禁止自动重连到接管同一端口的新容器。
	c := dataBus(t, mq.WithNATSOptions(nats.NoReconnect()))
	// data-writer 启动时异步创建持久消费者。EVENTS 使用 Interest 保留策略，必须先等它就绪。
	ready := probeCtx(t)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		_, err := c.JetStream().Consumer(ready, mq.PartitionStreamName(mq.StreamEvents, 0), dlqWriter)
		require.NoError(check, err, "等待 EVENTS_0 的 %s 消费者", dlqWriter)
	}, probeTimeout, iamPollInterval)
	ev := mq.Event{
		Subject: mq.EventSubject(0, mq.EventTypeEvent, tenant, idgen.New()), Type: mq.CETypeEventReported,
		ID: idgen.New(), Tenant: tenant, Data: []byte{0x0a, 0x03, 0xff},
	}
	require.Equal(t, target, dlqTarget(t), "验收期间 NATS 容器已更换，停止注入")
	ack, err := mq.NewPublisher(c, mq.PublisherOptions{Service: "processor"}).Publish(probeCtx(t), ev)
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	return ev, ack
}

func (g *gateway) awaitDLQ(t *testing.T, admin map[string]string, mid string) *datav1.DlqMessage {
	t.Helper()
	return g.awaitConsumerDLQ(t, admin, dlqSource, mid)
}

func (g *gateway) awaitConsumerDLQ(t *testing.T, admin map[string]string, source, mid string) *datav1.DlqMessage {
	t.Helper()
	var found *datav1.DlqMessage
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		var err error
		found, err = g.findDLQ(ctx, admin, source, mid)
		require.NoError(c, err)
		require.NotNil(c, found, "%s 未投递死信 mid=%s", source, mid)
	}, probeTimeout, iamPollInterval)
	return found
}

// 流中可能还有其他验收场景的消息，分页按本例唯一 mid 定位，不能假设首条即目标。
func (g *gateway) findDLQ(ctx context.Context, admin map[string]string, consumer, mid string) (*datav1.DlqMessage, error) {
	q := url.Values{"filter": {fmt.Sprintf("consumer = %q", consumer)}, "pageSize": {"50"}}
	for {
		r, err := g.tryCall(ctx, http.MethodGet, "/api/v1/dlqMessages?"+q.Encode(), nil, admin)
		if err != nil {
			return nil, err
		}
		if r.status != http.StatusOK {
			return nil, fmt.Errorf("查询死信返回 %d：%s", r.status, r.raw)
		}
		var page datav1.ListDlqMessagesResponse
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal([]byte(r.raw), &page); err != nil {
			return nil, fmt.Errorf("解析死信列表: %w", err)
		}
		for _, m := range page.GetDlqMessages() {
			if m.GetMid() == mid {
				return m, nil
			}
		}
		if page.GetNextPageToken() == "" {
			return nil, nil
		}
		q.Set("pageToken", page.GetNextPageToken())
	}
}

func (g *gateway) cleanupDLQ(t *testing.T, admin map[string]string, mid string) {
	t.Helper()
	g.cleanupConsumerDLQ(t, admin, dlqSource, mid)
}

func (g *gateway) cleanupConsumerDLQ(t *testing.T, admin map[string]string, consumer, mid string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	m, err := g.findDLQ(ctx, admin, consumer, mid)
	if !assert.NoError(t, err) || m == nil {
		return
	}
	r, err := g.tryCall(ctx, http.MethodPost, "/api/v1/"+m.GetName()+":discard",
		&datav1.DiscardDlqMessageRequest{Reason: "e2e 异常退出清理测试数据"}, admin)
	if assert.NoError(t, err) {
		assert.True(t, r.status/100 == 2 || r.status == http.StatusNotFound, r.raw)
	}
}
