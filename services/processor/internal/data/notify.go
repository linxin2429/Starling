package data

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type downlinkPublisher interface {
	Reply(ctx context.Context, node string, msg *eventv1.DownlinkMessage) error
}

// Trace 只尝试一次。辅助流没有空位时不能阻塞设备事件的发布。
func (p *Publisher) Trace(ctx context.Context, tr biz.MessageTrace) {
	select {
	case p.trace <- struct{}{}:
	default:
		p.metrics.bestEffort.WithLabelValues("trace").Inc()
		return
	}
	finish := func(_ mq.PubAck, err error) {
		defer p.release(p.trace)
		if err != nil {
			p.metrics.bestEffort.WithLabelValues("trace").Inc()
		}
	}
	if p.draining.Load() {
		finish(mq.PubAck{}, biz.ErrProcessing)
		return
	}
	part := mq.Partition(tr.DeviceID, len(p.events.names))
	ctx = messageContext(ctx, tr.TraceParent)
	msg, err := p.builder.Build(ctx, &mq.Event{
		Subject: mq.TraceSubject(part), Type: mq.CETypeMessageTraced, ID: tr.MID,
		Time: tr.ReceiveTime, Tenant: tr.TenantID, Payload: traceMessage(&tr),
	})
	if err == nil {
		_, err = p.pub.PublishMsgAsync(ctx, msg, mq.WithOnDone(finish))
	}
	if err != nil {
		finish(mq.PubAck{}, err)
	}
}

// Realtime 沿用 EVENTS 已发布的字节、租户、事件 ID 与时间。
func (p *Publisher) Realtime(ctx context.Context, e biz.Event, body []byte) {
	kind, typ := mq.EventTypeProp, mq.CETypePropertyReported
	if e.State != nil {
		kind, typ = mq.EventTypeStatus, mq.CETypeStatusChanged
	}
	err := p.pub.PublishCore(messageContext(ctx, e.TraceParent), mq.Event{
		Subject: mq.RealtimeSubject(e.TenantID, kind), Type: typ, ID: e.MID,
		Time: e.EventTime, Tenant: e.TenantID, Data: body,
	})
	if err != nil {
		p.metrics.bestEffort.WithLabelValues("realtime").Inc()
	}
}

// Reply 只给原连接发送 QoS0 系统应答，十秒后过期。
func (p *Publisher) Reply(ctx context.Context, r biz.Reply) {
	msg := &eventv1.DownlinkMessage{
		Mid: idgen.NewString(), Kind: eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY, TenantId: r.TenantID.String(),
		DeviceId: r.DeviceID.String(), GatewayId: optionalID(r.GatewayID),
		ProductKey: r.ProductKey, DeviceName: r.DeviceName,
		ConnectionId: r.ConnectionID, Topic: r.Topic, Payload: r.Payload,
		ExpireTime: timestamppb.New(p.clock.Now().Add(10 * time.Second)),
	}
	if err := p.down.Reply(messageContext(ctx, r.TraceParent), r.Node, msg); err != nil {
		p.metrics.bestEffort.WithLabelValues("reply").Inc()
	}
}
