package data

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Downlink 处理指令与广播请求和同步应答的单次订阅。
type Downlink struct {
	client *downlink.Client
	conn   *mq.Conn
	log    *slog.Logger
	clock  clock.Clock
}

// NewDownlink 对每个节点设置独立的两秒下行超时。
func NewDownlink(c *mq.Conn, clk clock.Clock, logger *slog.Logger) *Downlink {
	client := downlink.NewClient(c, downlink.ClientOptions{Service: "command", Timeout: 2 * time.Second})
	return &Downlink{client: client, conn: c, clock: clk, log: logger}
}

// Send 由接入层按设备当前会话投递，不携带查会话时的连接标识。
func (d *Downlink) Send(ctx context.Context, s biz.Session, c biz.Command, until time.Time) biz.Outcome {
	kind := eventv1.DownlinkKind_value["DOWNLINK_KIND_"+strings.ToUpper(string(c.Type))]
	msg := &eventv1.DownlinkMessage{
		Mid: c.ID.String(), Kind: eventv1.DownlinkKind(kind), TenantId: c.TenantID.String(),
		DeviceId:   c.DeviceID.String(),
		ProductKey: c.ProductKey, DeviceName: c.DeviceName, Topic: c.Topic, Payload: c.Payload, Qos: c.QoS,
		ExpireTime: stamp(until),
	}
	ack, err := d.client.Send(ctx, s.Node, msg)
	if err != nil {
		switch {
		case errors.Is(err, downlink.ErrNoResponders), errors.Is(err, downlink.ErrNotConnected):
			return biz.Outcome{Result: biz.Transient, RetryOnce: true}
		case errors.Is(err, downlink.ErrInvalidMessage):
			return biz.Outcome{Result: biz.Rejected, Detail: "request_invalid"}
		default:
			return biz.Outcome{Result: biz.Unknown, RetryOnce: errors.Is(err, downlink.ErrAckTimeout)}
		}
	}
	out := acknowledge(ack)
	// 通用 ERROR 未明确证明写入前拒绝。规则路径不能按 P2 的临时故障自动重发。
	if c.Rule != nil && out.Result == biz.Transient {
		out.Result = biz.Unknown
	}
	return out
}

func acknowledge(ack *eventv1.DeliveryAck) biz.Outcome {
	out := biz.Outcome{Detail: ack.GetDetail()}
	switch ack.GetResult() {
	case eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN:
		out.Result = biz.Written
	case eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED:
		out.Result = biz.NotSubscribed
	case eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION:
		out.Result = biz.NoSession
	case eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED:
		out.Result = biz.RateLimitedAck
	case eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED:
		out.Result = biz.ExpiredAck
	case eventv1.DeliveryResult_DELIVERY_RESULT_ERROR:
		switch ack.GetDetail() {
		case "topic_not_allowed", "request_invalid":
			out.Result = biz.Rejected
		case "node_draining":
			out.Result = biz.Draining
		default:
			out.Result = biz.Transient
		}
	default:
		out.Result = biz.Unknown
	}
	return out
}

// Broadcast 对每个接入节点只发送一次。写出 0 个连接也算节点已经回应。
func (d *Downlink) Broadcast(ctx context.Context, nodes []string, b biz.Broadcast, payload []byte) (int64, int64) {
	msg := &eventv1.DownlinkMessage{
		Mid: b.ID.String(), Kind: eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM, TenantId: b.TenantID.String(),
		ProductKey: b.ProductKey, Topic: b.Topic, Payload: payload, Qos: b.QoS,
		ExpireTime: stamp(d.clock.Now().Add(30 * time.Second)),
	}
	var responded, recipients int64
	for _, result := range d.client.Broadcast(ctx, nodes, msg) {
		if result.Err == nil && result.Ack.GetResult() == eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN {
			responded++
			recipients += int64(result.Ack.GetRecipientCount())
			continue
		}
		d.log.WarnContext(ctx, "广播未确认写出", "node", result.Node, "detail", result.Ack.GetDetail())
	}
	return responded, recipients
}

// Subscribe 先建立订阅并等待服务器确认。只用信号唤醒等待方，不从通知中获取业务结果。
func (d *Downlink) Subscribe(ctx context.Context, id uuid.UUID) (<-chan struct{}, func(), error) {
	ch := make(chan struct{}, 1)
	options := mq.SubscribeOptions{PendingMsgs: 1, PendingBytes: 1 << 20}
	confirm := d.conn.SubscriptionBarrier()
	sub, err := d.conn.Subscribe(ctx, mq.RPCReplySubject(id), options, func(context.Context, *mq.Message) {
		select {
		case ch <- struct{}{}:
		default:
		}
	})
	if err != nil {
		return nil, nil, err
	}
	stop := func() {
		if err := sub.Unsubscribe(); err != nil {
			d.log.WarnContext(ctx, "取消应答订阅失败", "command_id", id.String())
		}
	}
	if err := confirm(ctx); err != nil {
		stop()
		return nil, nil, err
	}
	return ch, stop, nil
}
