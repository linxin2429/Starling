package data

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

	"buf.build/go/protovalidate"
	googleuuid "github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// Realtime 通过 core NATS 订阅实时更新，每租户一个独立订阅，无队列组。
type Realtime struct {
	Conn    *mq.Conn
	Clock   clock.Clock
	Metrics *Metrics
	Options biz.RealtimeOptions
}

// Subscribe 在接收服务器确认之后返回。失败时撤销该次订阅，不能让旧回调影响后续认证。
func (r Realtime) Subscribe(ctx context.Context, tenant uuid.UUID, handle func(*biz.Update)) (biz.TenantStream, error) {
	topic := mq.RealtimeFilter(googleuuid.UUID(tenant))
	scope := route{prefix: strings.TrimSuffix(topic, ">"), id: tenant, tenant: tenant.String()}
	opts := mq.SubscribeOptions{PendingMsgs: r.Options.PendingMessages, PendingBytes: r.Options.PendingBytes}
	// SUB 的权限拒绝由 NATS 异步返回。建立前记录错误基线，确认时同时检查拒绝和 PONG。
	confirm := r.Conn.SubscriptionBarrier()
	sub, err := r.Conn.Subscribe(ctx, topic, opts, func(ctx context.Context, m *mq.Message) {
		// pkg/mq 已续接消息的 traceparent 并创建覆盖本回调的消费 span。
		r.consume(ctx, scope, m, handle)
	})
	if err != nil {
		return nil, fmt.Errorf("push: 建立实时订阅: %w", err)
	}
	stream := tenantStream{sub}
	if err := confirm(ctx); err != nil {
		return nil, fmt.Errorf("push: 确认实时订阅: %w", errors.Join(err, stream.Close()))
	}
	return stream, nil
}

type tenantStream struct{ sub *mq.Subscription }

// Dropped 获取该租户上游订阅的累计丢弃数。
func (s tenantStream) Dropped() (uint64, error) {
	n, err := s.sub.Dropped()
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, errors.New("push: 无效的订阅丢弃数")
	}
	return uint64(n), nil
}

// Close 停止接收新消息并等待最后一个回调返回。
func (s tenantStream) Close() error {
	if err := s.sub.Unsubscribe(); err != nil {
		return err
	}
	<-s.sub.Closed()
	return nil
}

// Watch 使用共享连接的事件，不在回调内发起网络请求。
func (r Realtime) Watch(h biz.Signals) func() {
	return r.Conn.Watch(func(event mq.ConnEvent) { connectionEvent(h, event) })
}

func connectionEvent(h biz.Signals, e mq.ConnEvent) {
	switch e.Kind {
	case mq.ConnDisconnected:
		h.UpstreamDown()
	case mq.ConnReconnected:
		h.UpstreamRestored()
	case mq.ConnSlowConsumer:
		parts := strings.Split(e.Subject, ".")
		if len(parts) != 3 {
			return
		}
		id, err := idgen.FromCompact(parts[1])
		if err == nil && e.Subject == mq.RealtimeFilter(id) {
			h.TenantOverflow(uuid.UUID(id))
		}
	}
}

type route struct {
	prefix string
	id     uuid.UUID
	tenant string
}

func (r route) kind(subject string) biz.Kind {
	suffix, ok := strings.CutPrefix(subject, r.prefix)
	if !ok {
		return 0
	}
	switch suffix {
	case mq.EventTypeProp:
		return biz.Property
	case mq.EventTypeStatus:
		return biz.Status
	case mq.EventTypeCmd:
		return biz.Command
	case "task":
		return biz.Task
	case "alarm":
		return biz.Alarm
	case "inbox":
		return biz.Inbox
	default:
		return 0
	}
}

type decoded struct {
	device       uuid.UUID
	recipient    uuid.UUID
	platform     bool
	task         biz.TaskKind
	creator      string
	platformTime time.Time
	encode       func() (biz.Frame, error)
}

const (
	invalid      = "invalid"
	unregistered = "unregistered"
	unmatched    = "unmatched"
	matched      = "matched"
)

func (r Realtime) consume(ctx context.Context, scope route, m *mq.Message, handle func(*biz.Update)) {
	start := r.Clock.Now()
	kind := scope.kind(m.Subject)
	msg, result := scope.decode(kind, m)
	if msg.platform {
		kind = biz.PlatformAlarm
	}
	if result == "" {
		if !msg.platformTime.IsZero() {
			age := max(0, r.Clock.Since(msg.platformTime).Seconds())
			metrics.ObserveCtx(ctx, r.Metrics.age.WithLabelValues(kind.String()), age)
		}
		result = unmatched
		handle(&biz.Update{
			Kind: kind, Device: msg.device, Recipient: msg.recipient, TaskKind: msg.task, Creator: msg.creator,
			Changed: msg.platformTime, Received: start,
			Origin: trace.SpanContextFromContext(ctx),
			Encode: func() (biz.Frame, error) {
				frame, err := msg.encode()
				result = matched
				if err != nil {
					result = invalid
				}
				return frame, err
			},
		})
	}
	r.Metrics.messages.WithLabelValues(kind.String(), result).Inc()
	if result == invalid && kind.BoundToGrant(msg.task) {
		r.Metrics.UpdateDropped(kind.String(), invalid)
	}
}

func (r route) decode(kind biz.Kind, m *mq.Message) (decoded, string) {
	if kind == 0 || r.id == uuid.Nil() || uuid.UUID(m.Tenant()) != r.id {
		return decoded{}, invalid
	}
	switch kind {
	case biz.Task:
		return r.task(m)
	case biz.Alarm:
		return r.alarm(m)
	case biz.Inbox:
		return r.inbox(m)
	case biz.PlatformAlarm:
		// 平台标记从已校验的 alarm 载荷取得，不存在单独的上游 subject。
		return decoded{}, invalid
	case biz.Property, biz.Status, biz.Command:
		return r.device(kind, m)
	}
	return decoded{}, invalid
}

func (r route) device(kind biz.Kind, m *mq.Message) (decoded, string) {
	var e eventv1.DeviceEvent
	if m.Unmarshal(&e) != nil || e.GetTenantId() != r.tenant {
		return decoded{}, invalid
	}
	if kind == biz.Command && e.GetDeviceId() == "" &&
		e.GetType() == eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND &&
		m.Type() == mq.CETypeCommandStateChanged {
		return decoded{}, unmatched
	}
	id, err := uuid.Parse(e.GetDeviceId())
	if err != nil {
		return decoded{}, invalid
	}
	out, ok := deviceUpdate(kind, m.Type(), &e)
	if !ok {
		return decoded{}, invalid
	}
	out.device = id
	return out, ""
}

func (r route) task(m *mq.Message) (decoded, string) {
	var update eventv1.TaskUpdate
	if m.Unmarshal(&update) != nil {
		return decoded{}, invalid
	}
	kind := biz.LookupTask(update.GetService(), update.GetKind())
	if update.GetTenantId() != r.tenant ||
		m.Type() != mq.TaskUpdatedType(update.GetService(), update.GetKind()) ||
		protovalidate.Validate(&update) != nil {
		return decoded{task: kind}, invalid
	}
	if kind == 0 {
		return decoded{}, unregistered
	}
	if !validTask(kind, &update) || biz.Task.BoundToGrant(kind) &&
		!validHintHeaders(m, update.GetService(), update.GetUpdateTime().AsTime()) {
		return decoded{task: kind}, invalid
	}
	return decoded{
		task: kind, creator: update.GetCreatedBy(), platformTime: update.GetUpdateTime().AsTime(),
		encode: func() (biz.Frame, error) { return taskFrame(&update) },
	}, ""
}

func deviceUpdate(kind biz.Kind, typ string, e *eventv1.DeviceEvent) (decoded, bool) {
	switch kind {
	case biz.Property:
		if typ != mq.CETypePropertyReported || e.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY ||
			!e.GetReceiveTime().IsValid() || !validPoints(e.GetProperty()) {
			return decoded{}, false
		}
		return decoded{
			platformTime: e.GetReceiveTime().AsTime(),
			encode:       func() (biz.Frame, error) { return propertyFrame(e) },
		}, true
	case biz.Status:
		if typ != mq.CETypeStatusChanged || e.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS {
			return decoded{}, false
		}
		frame, err := statusUpdate(e)
		return decoded{encode: func() (biz.Frame, error) { return encode(kind, frame) }}, err == nil
	case biz.Command:
		if typ != mq.CETypeCommandStateChanged || e.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND {
			return decoded{}, false
		}
		frame, err := commandUpdate(e)
		return decoded{
			platformTime: e.GetEventTime().AsTime(),
			encode:       func() (biz.Frame, error) { return encode(kind, frame) },
		}, err == nil
	case biz.Task, biz.Alarm, biz.PlatformAlarm, biz.Inbox:
	}
	return decoded{}, false
}
