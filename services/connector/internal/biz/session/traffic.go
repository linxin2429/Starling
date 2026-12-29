package session

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/otelx"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func (l *link) CanPublish(name string) bool {
	return l.hub.Auth.Source.Allowed(context.Background(), l.Session().Device, name, true)
}

func (l *link) ReservePublish(ctx context.Context, size int, deadline time.Time) (func(), error) {
	return l.hub.Uplink.ReserveInput(ctx, l.Session().DeviceID, size, deadline)
}

func (l *link) CanSubscribe(filter string) bool {
	return l.hub.Auth.Source.Allowed(context.Background(), l.Session().Device, filter, false)
}

func (l *link) SubscriptionRejected(filter string, reason biz.Reason) {
	l.hub.Metrics.SubscribeRejected.WithLabelValues(string(reason)).Inc()
	l.violation(context.Background(), biz.SubscribeRejected, reason, filter)
}

func (l *link) violation(ctx context.Context, kind biz.TraceKind, reason biz.Reason, name string) {
	s := l.Session()
	h := l.hub
	h.Traces.Reject(ctx, s, kind, reason, name)
	limited := reason == biz.TooFrequent
	if !l.flow.Rejected(limited) {
		return
	}
	if limited {
		h.Gate.Ban(ctx, s.Device)
		l.close(ctx, biz.TooFrequent)
	} else {
		l.close(ctx, biz.ProtocolError)
	}
}

// Publish 对失败和成功共用同一确认顺序。只有通过认证且仍在线的连接能开始新的消息提交。
func (l *link) Publish(m *biz.Message, done func(biz.Ack)) biz.Ack {
	h := l.hub
	h.Metrics.Received.WithLabelValues("mqtt").Inc()
	l.mu.RLock()
	if l.state != online {
		l.mu.RUnlock()
		h.Uplink.Record(m.QoS, biz.TakenOver)
		return biz.Ack{Result: biz.TakenOver}
	}
	s := l.session
	l.stream.BeginRead()
	l.mu.RUnlock()
	// 同步 QoS2 提交后，传输层仍要在读循环写 PUBREC。其余报文在此结束读取，
	// QoS1 的后续写入由有序确认队列独立跟踪。
	if m.QoS != 2 {
		defer l.stream.EndRead()
	}
	ctx, span := otelx.StartDeviceMessage(context.Background(), otelx.Tracer("connector"), "mqtt.publish", s.Debug)
	if m.QoS != 1 {
		defer span.End()
	}
	immediate := l.check(ctx, m)
	if immediate.Result != "" {
		h.Uplink.Record(m.QoS, immediate.Result)
	}
	if m.QoS == 2 {
		ack := immediate
		if ack.Result == "" {
			ack = h.Uplink.Commit(ctx, publication(s, m))
		}
		ack.Finish = l.stream.EndRead
		return ack
	}
	if m.QoS == 1 {
		finish := func(ack biz.Ack) { defer span.End(); done(ack) }
		var ack biz.Ack
		if immediate.Result != "" {
			ack = l.stream.Immediate(ctx, immediate, finish)
		} else {
			ack = l.stream.Submit(ctx, publication(s, m), finish)
		}
		if ack.Result != biz.Queued {
			span.End()
		}
		return ack
	}
	if immediate.Result != "" {
		return immediate
	}
	return h.Uplink.FireAndForget(ctx, publication(s, m))
}

func publication(s biz.Session, m *biz.Message) *biz.Envelope {
	e := biz.NewEnvelope(s, biz.PublishEvent, m.Received)
	e.Message = *m
	return e
}

func (l *link) check(ctx context.Context, m *biz.Message) biz.Ack {
	if l.Closing() != "" {
		return biz.Ack{Result: biz.TakenOver}
	}
	switch {
	case m.Problem == biz.ACLDenied:
		l.violation(ctx, biz.PublishRejected, m.Problem, m.Topic)
		return biz.Ack{Result: biz.Denied, Reason: m.Problem}
	case m.Problem != "":
		l.violation(ctx, biz.PublishRejected, m.Problem, m.Topic)
		return biz.Ack{Result: biz.Malformed, Reason: m.Problem}
	case !l.flow.Uplink(len(m.Payload)):
		l.violation(ctx, biz.PublishRejected, biz.TooFrequent, m.Topic)
		return biz.Ack{Result: biz.RateLimited, Reason: biz.TooFrequent}
	case combine(m.Topic):
		l.unsupported(ctx, m)
		return biz.Ack{Result: biz.Unsupported}
	default:
		return biz.Ack{}
	}
}

// P2 不代理子设备。即使请求正文非法，解析器也会尽量提取 ID，用于 501 应答。
func combineReply(body []byte) ([]byte, bool, error) {
	r, parseErr := alink.ParseRequest(body)
	payload, err := alink.EncodeReply(alink.Reply{ID: r.ID, Code: alink.CodeUnsupported, Msg: "not supported"})
	return payload, parseErr != nil && r.ID == "", err
}

func (l *link) unsupported(ctx context.Context, m *biz.Message) {
	payload, missingID, err := combineReply(m.Payload)
	if missingID {
		l.hub.Log.Debug("网关请求不含可用标识符")
	}
	if err != nil {
		l.hub.Log.Failure(ctx, "combine_reply", err)
		return
	}
	receipt := l.Deliver(&biz.Outbound{Topic: m.Topic + "_reply", QoS: 1, Payload: payload}, false)
	l.hub.Metrics.Downlink.WithLabelValues(receipt.Result).Inc()
}

// Deliver 在连接锁内再次核对状态，再由引擎计算实际 QoS、报文大小和发送配额。
func (l *link) Deliver(m *biz.Outbound, limited bool) biz.Receipt {
	l.down.Lock()
	defer l.down.Unlock()
	if reason := l.Closing(); reason != "" {
		if reason == biz.NodeDrain {
			return biz.Receipt{Result: biz.DeliveryError, Detail: "node_draining"}
		}
		return biz.Receipt{Result: biz.NoSession}
	}
	return l.wire.Deliver(m, func(byte) biz.Receipt {
		if limited && !l.flow.Downlink() {
			return biz.Receipt{Result: biz.Limited}
		}
		return biz.Receipt{}
	})
}

// Delivered 为设备确认的 QoS1 指令生成单独的送达信封。
func (l *link) Delivered(mid uuid.UUID, name string) {
	if l.Closing() != "" {
		return
	}
	e := biz.NewEnvelope(l.Session(), biz.DeliveredEvent, l.hub.Clock.Now())
	e.DownlinkID = mid
	e.Message.Topic = name
	e.Message.QoS = 1
	l.hub.Uplink.Delivered(context.Background(), e)
}
