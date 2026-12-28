package downlink

import (
	"context"
	"hash/fnv"
	"log/slog"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 每队列最多额外暂存 8 条。默认 16 个单播队列和 1 个广播队列，按 256 KiB 报文计约 34 MiB。
// 更大的积压留在 NATS 订阅内，由消息条数和字节双重上限约束。
const queueSize = 8

// 不允许调用方借接入节点的发布权限向任意 subject 发送消息。
var inboxPattern = regexp.MustCompile(`^_INBOX(\.[A-Za-z0-9_-]+)+$`)

type delivery struct {
	req     *mq.Message
	msg     *eventv1.DownlinkMessage
	parent  trace.Span
	service string
}

type dispatcher struct {
	node       string
	pub        *mq.Publisher
	logger     *slog.Logger
	handler    Handler
	onRejected func()
	ordered    []chan delivery
	broadcasts chan delivery
	stop       <-chan struct{}
}

func newDispatcher(conn *mq.Conn, node string, h Handler, opts ServeOptions, stop <-chan struct{}) *dispatcher {
	d := &dispatcher{
		node: node, pub: mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"}),
		logger: conn.Logger(), handler: h, onRejected: opts.OnRejected, stop: stop,
		ordered: make([]chan delivery, opts.Workers), broadcasts: make(chan delivery, queueSize),
	}
	for i := range d.ordered {
		d.ordered[i] = make(chan delivery, queueSize)
	}
	return d
}

// enqueue 由 NATS 针对同一个订阅串行调用，工作协程只读各自的队列。
func (d *dispatcher) enqueue(ctx context.Context, req *mq.Message) {
	msg := &eventv1.DownlinkMessage{}
	err := req.Unmarshal(msg)
	req.Data = nil // 解析后不在队列里保留第二份报文。
	kind := routeOf(msg)
	service := strings.TrimPrefix(req.Source(), "/iot/")
	if err != nil || !validEnvelope(req, msg, kind, service) || !validRequest(msg, kind) {
		d.reject(ctx, req, kind, "request_invalid")
		return
	}
	item := delivery{req: req, msg: msg, service: service, parent: trace.SpanFromContext(ctx)}
	if kind == broadcast {
		select {
		case d.broadcasts <- item:
		default:
			d.reject(ctx, req, kind, "publish_failed")
		}
		return
	}
	// 指令和系统应答共用有序队列。满时阻塞回调，把积压留给 NATS 的待处理上限。
	select {
	case d.ordered[shard(msg, len(d.ordered))] <- item:
	case <-d.stop:
	}
}

func shard(msg *eventv1.DownlinkMessage, workers int) int64 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(msg.ProductKey + "." + msg.DeviceName)) // hash.Hash.Write 不返回错误。
	return int64(h.Sum32()) % int64(workers)
}

func validEnvelope(req *mq.Message, msg *eventv1.DownlinkMessage, kind route, service string) bool {
	if req.ID() != msg.Mid || req.Header.Get(mq.HeaderTenant) != msg.TenantId ||
		!allowsService(msg.Kind, service) || !validHeaders(req, mq.CETypeDownlinkRequested, service) {
		return false
	}
	if kind == systemReply {
		return req.Reply == ""
	}
	return inboxPattern.MatchString(req.Reply)
}

func (d *dispatcher) reject(ctx context.Context, req *mq.Message, kind route, detail string) {
	if d.onRejected != nil {
		d.onRejected()
	}
	trace.SpanFromContext(ctx).SetStatus(codes.Error, detail)
	d.logger.WarnContext(ctx, "拒绝下行请求", "node", d.node, "detail", detail)
	if kind == systemReply || !inboxPattern.MatchString(req.Reply) || req.Tenant() == uuid.Nil ||
		parseID(req.ID()) == uuid.Nil {
		return
	}
	d.reply(ctx, req, &eventv1.DeliveryAck{
		Mid: req.ID(), Node: d.node, Result: eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, Detail: detail,
	})
}

func (d *dispatcher) consume(ctx context.Context, queue <-chan delivery) {
	for item := range queue {
		if ctx.Err() != nil {
			return
		}
		d.deliver(ctx, item)
	}
}

func (d *dispatcher) deliver(ctx context.Context, item delivery) {
	ctx = trace.ContextWithSpan(mq.ExtractTrace(ctx, item.req.Header), item.parent)
	tracer := item.parent.TracerProvider().Tracer("github.com/linxin2429/Starling/pkg/downlink")
	ctx, span := tracer.Start(ctx, "downlink.deliver")
	defer span.End()
	defer func() {
		// 处理器故障时可能已经写入设备，不能回执 ERROR 让发送方误以为确定未写出。
		if recover() != nil {
			span.SetStatus(codes.Error, "handler_panic")
			d.logger.ErrorContext(ctx, "下行处理器异常退出", "mid", item.req.ID())
		}
	}()

	wantAck := item.req.Reply != ""
	fanout := item.msg.DeviceId == ""
	ctx = context.WithValue(ctx, sourceKey{}, item.service)
	result := d.handler(ctx, item.msg, wantAck)
	if !wantAck {
		return
	}
	ack := &eventv1.DeliveryAck{
		Mid: item.req.ID(), Node: d.node, Result: result.GetResult(),
		Detail: result.GetDetail(), RecipientCount: result.GetRecipientCount(),
	}
	if !validAck(ack, fanout) {
		span.SetStatus(codes.Error, "invalid_ack")
		d.logger.ErrorContext(ctx, "下行处理器返回无效回执", "mid", item.req.ID())
		return
	}
	d.reply(ctx, item.req, ack)
}

func (d *dispatcher) reply(ctx context.Context, req *mq.Message, ack *eventv1.DeliveryAck) {
	if err := d.pub.Reply(ctx, req, mq.Event{
		Type: mq.CETypeDownlinkAcknowledged, Tenant: req.Tenant(), Payload: ack,
	}); err != nil {
		trace.SpanFromContext(ctx).SetStatus(codes.Error, "reply_failed")
		d.logger.WarnContext(ctx, "发布下行回执失败", "mid", req.ID(), log.Err(err))
	}
}
