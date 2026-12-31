package service

import (
	"cmp"
	"context"
	"errors"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Notifications 由发送侧转发原始应答。
type Notifications interface {
	Notify(context.Context, uuid.UUID, *mq.Message) error
}

// Skips 对模拟事件及未知定时器分别计数。
type Skips interface{ Ignored(string) }

// Consumers 使用 PG 条件写和确定的定时器版本处理重复投递。
type Consumers struct {
	use           *biz.UseCase
	notifications Notifications
	metrics       Skips
}

// NewConsumers 将四类事件处理器绑定到同一个领域服务。
func NewConsumers(use *biz.UseCase, n Notifications, metrics Skips) *Consumers {
	return &Consumers{use: use, notifications: n, metrics: metrics}
}

// consumerMaxDeliver 是 command 四个消费者的最大投递次数（均按 ADR-0041 幂等）：
// 配合默认指数退避（基础 1s、上限 5m，MQ-49），8 次投递的最短累计退避（抖动下限 50%）为 63.5s、
// 名义 127s，可覆盖约 17s 的 PostgreSQL 停顿与常规主从切换；升级时由 JetStream 原地更新，
// 不依赖 consumer 级 BackOff。
const consumerMaxDeliver = 8

// Specs 为每个分区创建独立的同名 durable，定时器只消费 TIMERS。
func (c *Consumers) Specs(partitions int) []mq.ConsumerSpec {
	specs := make([]mq.ConsumerSpec, 0, 4)
	for _, kind := range []string{mq.EventTypeReply, mq.EventTypeDelivery, mq.EventTypeStatus, "timer"} {
		spec := mq.ConsumerSpec{
			Service: "command", Durable: "command-" + kind, AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second,
			MaxDeliver: consumerMaxDeliver, MaxAckPending: 500, BatchSize: 64, Concurrency: 8,
		}
		if kind == "timer" {
			spec.Streams = []string{mq.StreamTimers}
			spec.FilterSubjects = []string{mq.TimerSubject("command", ">")}
			spec.Handler = mq.Route(map[string]mq.Handler{mq.CETypeTimerFired: c.Timer})
		} else {
			spec.Streams = mq.EventsStreamNames(partitions)
			spec.FilterSubjects = []string{mq.EventTypeFilter(kind)}
			ceType := mq.CETypeServiceReplied
			switch kind {
			case mq.EventTypeDelivery:
				ceType = mq.CETypeCommandDelivered
			case mq.EventTypeStatus:
				ceType = mq.CETypeStatusChanged
				spec.MaxAckPending = 1000
			default:
			}
			spec.Handler = mq.Route(map[string]mq.Handler{ceType: c.Device})
		}
		specs = append(specs, spec)
	}
	return specs
}

var errMalformed = errors.New("command: 消息身份或载荷不匹配")

// Device 校验租户和载荷后按类型分发，模拟的回执绝不参与真实指令的判定。
func (c *Consumers) Device(ctx context.Context, d *mq.Delivery) error {
	var ev eventv1.DeviceEvent
	if err := d.Unmarshal(&ev); err != nil {
		return mq.Permanent(err)
	}
	tenant := d.Tenant()
	device, err := idgen.Parse(ev.GetDeviceId())
	if err != nil || device == uuid.Nil || tenant == uuid.Nil || tenant.String() != ev.GetTenantId() ||
		!ev.GetEventTime().IsValid() {
		return mq.Permanent(errMalformed)
	}
	if ev.GetSimulated() {
		c.metrics.Ignored("simulated")
		return nil
	}
	k := biz.Key{TenantID: tenant, ID: device}
	at := ev.GetEventTime().AsTime()
	if d.Type() == mq.CETypeStatusChanged {
		if ev.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS || ev.GetConnectivity() == nil {
			return mq.Permanent(errMalformed)
		}
		status := ev.GetConnectivity()
		if status.GetState() != eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE {
			return nil
		}
		if status.GetEpoch() < 1 {
			return mq.Permanent(errMalformed)
		}
		return c.use.Online(ctx, k, status.GetEpoch(), at)
	}
	feedback, ok := asFeedback(d.Type(), &ev, k, at)
	if !ok {
		return mq.Permanent(errMalformed)
	}
	return c.use.Receive(ctx, feedback, func(ctx context.Context, mid uuid.UUID) error {
		return c.notifications.Notify(ctx, mid, &d.Message)
	})
}

func asFeedback(typ string, ev *eventv1.DeviceEvent, k biz.Key, at time.Time) (biz.Feedback, bool) {
	f := biz.Feedback{Device: k, At: at}
	switch typ {
	case mq.CETypeCommandDelivered:
		if ev.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY || ev.GetDelivery() == nil {
			return f, false
		}
		f.MessageID = ev.GetDelivery().GetCommandMid()
	case mq.CETypeServiceReplied:
		if ev.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY || ev.GetReply() == nil {
			return f, false
		}
		reply := ev.GetReply()
		f.MessageID = cmp.Or(reply.GetCommandMid(), reply.GetDeviceMessageId())
		f.Reply = &biz.Reply{
			Code: reply.GetCode(), Message: reply.GetMessage(),
			Output: []byte(reply.GetDataJson()), At: at,
		}
	default:
		return f, false
	}
	return f, true
}

// Timer 只有命中当前租约才指定 NAK 延迟，其他可恢复错误使用消息总线退避策略。
func (c *Consumers) Timer(ctx context.Context, d *mq.Delivery) error {
	var event eventv1.TimerFired
	if err := d.Unmarshal(&event); err != nil {
		return mq.Permanent(err)
	}
	if err := protovalidate.Validate(&event); err != nil {
		return mq.Permanent(err)
	}
	tenant := d.Tenant()
	if tenant == uuid.Nil || tenant.String() != event.GetTenantId() || event.GetOwner() != "command" ||
		d.Subject != mq.TimerSubject("command", event.GetKind()) {
		return mq.Permanent(errMalformed)
	}
	ok, err := c.use.Fire(ctx, biz.Intent{
		TenantID: tenant, Kind: event.GetKind(), Key: event.GetKey(), Version: event.GetVersion(),
		FireAt: event.GetFireTime().AsTime(),
	})
	if !ok {
		c.metrics.Ignored("unknown_timer")
		return mq.ErrSkip
	}
	if errors.Is(err, biz.ErrBadTimer) {
		return mq.Permanent(err)
	}
	if busy, yes := errors.AsType[*biz.Deferred](err); yes {
		return mq.Retry(err, busy.Delay)
	}
	return err
}
