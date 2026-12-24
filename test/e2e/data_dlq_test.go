//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

const (
	dlqWriter = "data-writer-tdengine"
	dlqSource = "dlqConsumers/data." + dlqWriter
)

// TestDataDLQOverGateway 从 EVENTS 投递非法事件，经过 data-writer 失败路径和网关运维接口，再核对原租户的审计。
func TestDataDLQOverGateway(t *testing.T) {
	g := newGateway(t)
	tn, owner := g.tenantAdmin(t)
	admin := g.padm(t)
	c, event, ack := publishInvalidEvent(t, uuid.MustParse(tn.id))
	mid := event.ID.String()
	t.Cleanup(func() {
		if t.Failed() {
			g.cleanupDLQ(t, admin, mid)
		}
	})

	first := g.awaitDLQ(t, admin, mid)
	require.Equal(t, dlqSource, first.GetConsumer())
	require.Equal(t, tn.name, first.GetTenant())
	require.Equal(t, event.Type, first.GetEventType())
	require.Equal(t, event.Subject, first.GetSubject())
	require.Equal(t, fmt.Sprintf("%s/%d", ack.Stream, ack.Sequence), first.GetOrigin())
	require.Contains(t, first.GetReason(), "permanent")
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
	denied := owner.call(t, http.MethodGet, path, nil)
	require.Equal(t, http.StatusForbidden, denied.status, denied.raw)
	asTenant := gwWith(admin, map[string]string{"X-Tenant-Id": tn.id})
	delegated := g.call(t, http.MethodGet, path, nil, asTenant)
	require.Equal(t, http.StatusForbidden, delegated.status, delegated.raw)
	var detail datav1.DlqMessage
	g.call(t, http.MethodGet, path, nil, admin).decode(t, &detail)
	require.Equal(t, event.Data, detail.GetPayload())
	require.Empty(t, detail.GetPayloadJson())
	require.EqualValues(t, len(event.Data), detail.GetPayloadSizeBytes())

	// 只订阅本例的租户与产品，在重放前确认订阅已生效，直接核对线上消息的身份与重放头。
	sub, err := c.NATS().SubscribeSync(event.Subject)
	require.NoError(t, err)
	require.NoError(t, c.NATS().FlushWithContext(probeCtx(t)))
	var replay datav1.ReplayDlqMessageResponse
	g.call(t, http.MethodPost, path+":replay", &datav1.ReplayDlqMessageRequest{}, admin).decode(t, &replay)
	require.EqualValues(t, 1, replay.GetReplayCount())
	require.False(t, replay.GetDuplicate())
	replayed, err := sub.NextMsgWithContext(probeCtx(t))
	require.NoError(t, err)
	require.Equal(t, event.Data, replayed.Data)
	require.Equal(t, mid, replayed.Header.Get(mq.HeaderID))
	require.Equal(t, mid+"-r1", replayed.Header.Get(mq.HeaderMsgID))
	require.Equal(t, "1", replayed.Header.Get(mq.HeaderReplay))
	require.Empty(t, replayed.Header.Get(mq.HeaderDLQSubject))
	g.requireDLQGone(t, admin, path)

	// 重放不修复非法正文，应再次投递到原消费者，生成一条新的死信。
	second := g.awaitDLQ(t, admin, mid)
	require.NotEqual(t, first.GetName(), second.GetName())
	require.NotEqual(t, first.GetOrigin(), second.GetOrigin())
	require.Equal(t, first.GetSubject(), second.GetSubject())
	require.EqualValues(t, 1, second.GetReplayCount())
	path = "/api/v1/" + second.GetName()
	discard := &datav1.DiscardDlqMessageRequest{Reason: "e2e 已验证非法事件重放"}
	discarded := g.call(t, http.MethodPost, path+":discard", discard, admin)
	require.Equal(t, 2, discarded.status/100, discarded.raw)
	g.requireDLQGone(t, admin, path)

	for _, entry := range []struct{ action, name string }{
		{"viewed", first.GetName()}, {"replay_requested", first.GetName()}, {"discard_requested", second.GetName()},
	} {
		filter := fmt.Sprintf("source = %q AND action = %q AND resource_name = %q", "data", entry.action, entry.name)
		// tenant_admin 不含审计查看权限，平台管理员代租户读取原记录。
		logs := g.waitAuditLogs(t, asTenant, filter, "死信操作审计应归属原租户")
		record := logs[0]
		require.Equal(t, tn.name, record.GetTenant())
		require.Empty(t, record.GetSourceAuditLog())
		require.Equal(t, g.admin, record.GetActorId())
		require.Equal(t, iamv1.AuditLog_RESULT_SUCCEEDED, record.GetResult())
		require.Equal(t, mid, record.GetNewValue().GetFields()["mid"].GetStringValue())
	}
}

func (g *gateway) requireDLQGone(t *testing.T, admin map[string]string, path string) {
	t.Helper()
	r := g.call(t, http.MethodGet, path, nil, admin)
	require.Equal(t, http.StatusNotFound, r.status, r.raw)
	require.Equal(t, "DLQ_MESSAGE_NOT_FOUND", r.body.Reason)
}

func dataBus(t *testing.T) *mq.Conn {
	t.Helper()
	e := requireEnv(t, "HOST", "NATS_PORT", "NATS_USER", "NATS_PASSWORD")
	cfg := mq.DefaultConfig()
	cfg.Name = "iot-e2e-data-dlq"
	cfg.Servers = []string{"nats://" + net.JoinHostPort(e["HOST"], e["NATS_PORT"])}
	cfg.User, cfg.Password = e["NATS_USER"], e["NATS_PASSWORD"]
	ctx := probeCtx(t)
	c, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close(context.WithoutCancel(ctx))) })
	return c
}

// 合法信封携带截断的 protobuf。只发 event，避免触发属性最新值、设备状态等其他消费者。
func publishInvalidEvent(t *testing.T, tenant uuid.UUID) (*mq.Conn, mq.Event, mq.PubAck) {
	t.Helper()
	c := dataBus(t)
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
	ack, err := mq.NewPublisher(c, mq.PublisherOptions{Service: "processor"}).Publish(probeCtx(t), ev)
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	return c, ev, ack
}

func (g *gateway) awaitDLQ(t *testing.T, admin map[string]string, mid string) *datav1.DlqMessage {
	t.Helper()
	var found *datav1.DlqMessage
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		var err error
		found, err = g.findDLQ(ctx, admin, dlqSource, mid)
		require.NoError(c, err)
		require.NotNil(c, found, "data-writer 未投递死信 mid=%s", mid)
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
