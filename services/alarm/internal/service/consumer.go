package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"time"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/observe"
)

const (
	timerDurable  = "alarm-timer"
	notifyDurable = "alarm-notify"
	deliveryType  = "iot.notify.delivery.changed.v1"
	inspection    = "orphan_check"
)

// Inbox 在本地状态事务内幂等确认到期和投递结果。巡检只写入待办。
type Inbox interface {
	Consume(ctx context.Context, tenant, durable, id string, fn func(context.Context) error) error
	EnqueueInspection(ctx context.Context, day int64) error
}

// Consumers 只接受由受信 scheduler 或 notify 产生的已声明消息。
type Consumers struct {
	Engine  *biz.Engine
	Inbox   Inbox
	Metrics *observe.Metrics
}

// Specs 返回逐条处理、显式确认的两个 durable，任务使用独立的 LRO 执行器。
func (c *Consumers) Specs() []mq.ConsumerSpec {
	return []mq.ConsumerSpec{
		consumer(timerDurable, mq.StreamTimers, "timer.alarm.>", c.timer),
		consumer(notifyDurable, mq.StreamDomain, mq.DomainSubject("notify", "delivery", "changed"), c.delivery),
	}
}

func consumer(name, stream, subject string, handle mq.Handler) mq.ConsumerSpec {
	return mq.ConsumerSpec{
		Service: "alarm", Durable: name, Streams: []string{stream}, FilterSubjects: []string{subject},
		AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second, MaxDeliver: 5,
		MaxAckPending: 1024, BatchSize: 32, Concurrency: 4,
		Handler: handle,
	}
}

func validHeaders(m *mq.Message) bool {
	for _, key := range []string{
		mq.HeaderSpecVersion, mq.HeaderContentType, mq.HeaderType, mq.HeaderID, mq.HeaderTime,
		mq.HeaderSource, mq.HeaderTenant, mq.HeaderMsgID,
	} {
		if len(m.Header[key]) != 1 {
			return false
		}
	}
	return m.Header.Get(mq.HeaderSpecVersion) == mq.SpecVersion &&
		m.Header.Get(mq.HeaderContentType) == mq.ContentTypeProto && len(m.Header[mq.HeaderReplay]) <= 1
}

func validEnvelope(m *mq.Message, source, id, tenant string, at time.Time, allowReplay bool) bool {
	if !validHeaders(m) || m.Source() != "/iot/"+source || !biz.IsID(id) || !biz.IsID(tenant) ||
		m.ID() != id || m.Tenant().String() != tenant ||
		!m.Time().Equal(at.Truncate(time.Millisecond)) {
		return false
	}
	msgID := id
	if r := m.Replay(); r > 0 && allowReplay {
		msgID += "-r" + strconv.Itoa(r)
	} else if len(m.Header[mq.HeaderReplay]) != 0 {
		return false
	}
	return m.Header.Get(mq.HeaderMsgID) == msgID
}

func timerEvent(m *mq.Message) (*eventv1.TimerFired, error) {
	if m.Type() != mq.CETypeTimerFired {
		return nil, mq.ErrSkip
	}
	var v eventv1.TimerFired
	if m.Unmarshal(&v) != nil || protovalidate.Validate(&v) != nil || len(v.ProtoReflect().GetUnknown()) != 0 {
		return nil, mq.Permanent(biz.ErrSignal)
	}
	if !acceptedTimer(m, &v) {
		return nil, mq.Permanent(biz.ErrSignal)
	}
	switch v.GetKind() {
	case inspection:
		if v.GetTenantId() != audit.PlatformTenantID || !validInspection(&v) {
			return nil, mq.Permanent(biz.ErrSignal)
		}
	case biz.StormTimer, biz.EscalationTimer:
		if !biz.IsID(v.GetKey()) {
			return nil, mq.Permanent(biz.ErrSignal)
		}
	default:
		return nil, mq.Permanent(biz.ErrSignal)
	}
	return &v, nil
}

func acceptedTimer(m *mq.Message, v *eventv1.TimerFired) bool {
	if v.GetOwner() != "alarm" || v.GetVersion() <= 0 || m.Subject != mq.TimerSubject("alarm", v.GetKind()) ||
		!validEnvelope(m, "scheduler", v.GetFireId(), v.GetTenantId(),
			v.GetFireTime().AsTime(), v.GetKind() != inspection) ||
		len(v.GetPayload()) != 0 || v.GetCronRevision() != 0 || v.GetOccurrenceId() != "" || v.GetOccurrenceSeq() != 0 {
		return false
	}
	return true
}

func validInspection(v *eventv1.TimerFired) bool {
	at := v.GetFireTime().AsTime().UTC()
	return v.GetKey() == inspection && at.Hour() == 2 && at.Minute() == 5 && at.Equal(at.Truncate(time.Minute)) &&
		at.Format("20060102") == strconv.FormatInt(v.GetVersion(), 10)
}

func (c *Consumers) timer(ctx context.Context, d *mq.Delivery) error {
	v, err := timerEvent(&d.Message)
	if err != nil {
		return err
	}
	proof := biz.Proof{
		TenantID: v.GetTenantId(), Kind: v.GetKind(), Key: v.GetKey(), FireID: v.GetFireId(),
		Version: v.GetVersion(), FireAt: contract.Time(v.GetFireTime()), State: biz.Fired,
		PayloadDigest: sha256.Sum256(v.GetPayload()),
	}
	err = c.Inbox.Consume(ctx, proof.TenantID, timerDurable, v.GetFireId(), func(ctx context.Context) error {
		if proof.Kind == inspection {
			if proof.FireAt.After(c.Engine.Clock.Now()) {
				return mq.Permanent(biz.ErrSignal)
			}
			return c.Inbox.EnqueueInspection(ctx, proof.Version)
		}
		return c.Engine.Fire(ctx, proof)
	})
	return classifyEvent(err)
}

func deliveryEvent(m *mq.Message) (biz.Receipt, error) {
	var zero biz.Receipt
	if m.Type() != deliveryType {
		return zero, mq.ErrSkip
	}
	var v notifyv1.DeliveryChanged
	ev, err := broadcast.DecodeDomainEvent(m, deliveryType, &v)
	if err != nil || ev.GetType() != "notify.delivery.changed" || ev.GetSource() != "notify" ||
		ev.GetAggregateType() != "delivery" || ev.GetAggregateId() != v.GetNotificationId() ||
		ev.GetAggregateVersion() != v.GetRevision() || ev.GetOccurTime().CheckValid() != nil {
		return zero, mq.Permanent(biz.ErrSignal)
	}
	at := ev.GetOccurTime().AsTime()
	if m.Subject != mq.DomainSubject("notify", "delivery", "changed") ||
		!validEnvelope(m, "notify", ev.GetId(), ev.GetTenantId(), at, false) || !at.Equal(v.GetUpdatedAt().AsTime()) {
		return zero, mq.Permanent(biz.ErrSignal)
	}
	if v.GetSource() == eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE {
		return zero, mq.ErrSkip
	}
	result, err := contract.Receipt(&v)
	return result, mq.Permanent(err)
}

func (c *Consumers) delivery(ctx context.Context, d *mq.Delivery) error {
	r, err := deliveryEvent(&d.Message)
	if err != nil {
		return err
	}
	tenant := d.Tenant().String()
	r, err = c.Engine.VerifyReceipt(ctx, tenant, r)
	if err == nil {
		err = c.Inbox.Consume(ctx, tenant, notifyDurable, d.ID(), func(ctx context.Context) error {
			return c.Engine.Delivery(ctx, tenant, r)
		})
	}
	if errors.Is(err, biz.ErrSignal) || errorx.IsCode(err, errorx.CodeNotFound) {
		c.Metrics.Integrity(ctx, "revision")
	}
	return classifyEvent(err)
}

func classifyEvent(err error) error {
	if errors.Is(err, biz.ErrSignal) || errorx.IsCode(err, errorx.CodeNotFound) {
		return mq.Permanent(err)
	}
	return err
}
