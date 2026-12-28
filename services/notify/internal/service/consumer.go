package service

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

const timerKind = "orphan_check"

var malformed = mq.Permanent(errors.New("notify: 事件身份、信封或内容不符合约定"))

// ConsumerSpecs 分别创建业务请求和巡检的持久消费者配置。去重由租户接管事务处理。
func (a *API) ConsumerSpecs() []mq.ConsumerSpec {
	return []mq.ConsumerSpec{
		{
			Service: "notify", Durable: "notify-send", Streams: []string{mq.StreamNotify},
			FilterSubjects: []string{mq.NotifyRequestFilter()}, AckWait: 30 * time.Second,
			HandlerTimeout: 5 * time.Second,
			BatchSize:      32, Concurrency: 8, MaxAckPending: 1024, MaxDeliver: 5,
			Handler: mq.Route(map[string]mq.Handler{mq.CETypeNotificationRequested: a.request}),
		},
		{
			Service: "notify", Durable: "notify-timer", Streams: []string{mq.StreamTimers},
			FilterSubjects: []string{mq.TimerSubject("notify", timerKind)},
			AckWait:        30 * time.Second, HandlerTimeout: 10 * time.Second,
			BatchSize: 1, Concurrency: 1, MaxAckPending: 32, MaxDeliver: 5,
			Handler: mq.Route(map[string]mq.Handler{mq.CETypeTimerFired: a.timer}),
		},
	}
}

// 仅允许来源按原 ce-id 递增传输补偿编号。业务身份仍须按首发 mid 和回源摘要核实。
// 死信头、重复或歧义头、无编号重放及巡检重放始终拒绝。
func validTransportID(d *mq.Delivery) bool {
	for name := range d.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "iot-dlq-") || strings.HasPrefix(lower, "ce-") && name != lower {
			return false
		}
		if strings.EqualFold(name, mq.HeaderMsgID) && name != mq.HeaderMsgID ||
			strings.EqualFold(name, mq.HeaderReplay) && name != mq.HeaderReplay {
			return false
		}
	}
	id := d.Header.Get(mq.HeaderMsgID)
	values, replayed := d.Header[mq.HeaderReplay]
	if !replayed {
		return id == d.ID()
	}
	if len(values) != 1 || d.Header.Get(mq.HeaderType) != mq.CETypeNotificationRequested {
		return false
	}
	n, err := strconv.ParseInt(values[0], 10, 64)
	return err == nil && n > 0 && strconv.FormatInt(n, 10) == values[0] && id == d.ID()+"-r"+values[0]
}

func validHeaders(d *mq.Delivery) bool {
	for _, key := range []string{
		mq.HeaderMsgID, mq.HeaderSpecVersion, mq.HeaderID, mq.HeaderType, mq.HeaderTenant, mq.HeaderSource,
		mq.HeaderTime, mq.HeaderContentType,
	} {
		if len(d.Header[key]) != 1 {
			return false
		}
	}
	return d.Header.Get(mq.HeaderSpecVersion) == mq.SpecVersion &&
		d.Header.Get(mq.HeaderContentType) == mq.ContentTypeProto &&
		validTransportID(d) &&
		d.Header.Get(mq.HeaderTenant) == d.Tenant().String() &&
		d.Header.Get(mq.HeaderTime) == d.Time().UTC().Format(mq.TimeLayout)
}

func (a *API) request(ctx context.Context, d *mq.Delivery) error {
	var req eventv1.NotificationRequested
	if len(d.Data) > 8192 || !validHeaders(d) || d.Unmarshal(&req) != nil {
		return malformed
	}
	digest, err := notifyclient.Digest(&req)
	if err != nil {
		return malformed
	}
	src := source(req.GetSource())
	t := d.Tenant()
	at := req.GetOccurredAt().AsTime()
	if t.Version() != 7 || req.GetTenantId() != t.String() || d.Subject != mq.NotifySubject(t, "request") ||
		d.Source() != "/iot/"+strings.ToLower(src) || d.ID() != req.GetMid() ||
		!at.Truncate(time.Millisecond).Equal(d.Time()) || at.After(a.clock.Now()) {
		return malformed
	}
	intent, err := readIntent(&req)
	if err != nil {
		return malformed
	}
	intent.Digest = digest[:]
	return a.system.Stage(ctx, t, intent)
}

// readIntent 在共享摘要校验通过后再限定动作和资源 ID 的版本。
func readIntent(req *eventv1.NotificationRequested) (*biz.Intent, error) {
	raw := []string{req.GetMid(), req.GetNotificationId(), req.GetActionId(), req.GetRouteId()}
	ids, err := parseList(raw, objectID)
	if err != nil {
		return nil, err
	}
	// RULE 以动作 ID 作为稳定 outbox mid。业务通知 ID 仍必须独立。
	if ids[0] == ids[1] || ids[1] == ids[2] ||
		ids[0] == ids[2] && req.GetSource() != eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE {
		return nil, malformed
	}
	root, err := uuid.Parse(req.GetRootMid())
	if err != nil {
		return nil, err
	}
	cause, err := uuid.Parse(req.GetCausationMid())
	if err != nil {
		return nil, err
	}
	vars, err := parseList(req.GetVariables(), value)
	if err != nil {
		return nil, err
	}
	return &biz.Intent{
		MID: ids[0], ID: ids[1], ActionID: ids[2], Route: biz.Reference{
			ID:      ids[3],
			Version: req.GetRouteRevision(),
		},
		RootMID: root, CausationMID: cause, Source: source(req.GetSource()), BusinessKey: req.GetBusinessKey(),
		OccurredAt: req.GetOccurredAt().AsTime(), ExpiresAt: req.GetExpiresAt().AsTime(),
		Variables: vars, Hop: req.GetHop(),
	}, nil
}

func (a *API) timer(ctx context.Context, d *mq.Delivery) error {
	var fire eventv1.TimerFired
	if !validHeaders(d) || d.Unmarshal(&fire) != nil || protovalidate.Validate(&fire) != nil {
		return malformed
	}
	if d.Subject != mq.TimerSubject("notify", timerKind) || d.Source() != "/iot/scheduler" ||
		d.ID() != fire.GetFireId() ||
		d.Tenant().String() != audit.PlatformTenantID || fire.GetTenantId() != audit.PlatformTenantID {
		return malformed
	}
	id, err := objectID(fire.GetFireId())
	if err != nil || !validFire(&fire, d.Time(), a.clock.Now()) {
		return malformed
	}
	return a.system.OrphanCheck(ctx, id, fire.GetFireTime().AsTime())
}

func validFire(fire *eventv1.TimerFired, at, now time.Time) bool {
	when := fire.GetFireTime().AsTime()
	day := when.Truncate(24 * time.Hour)
	return fire.GetOwner() == "notify" && fire.GetKind() == timerKind &&
		fire.GetKey() == timerKind && len(fire.GetPayload()) == 0 &&
		fire.GetCronRevision() == 0 && fire.GetOccurrenceId() == "" && fire.GetOccurrenceSeq() == 0 &&
		when.Equal(at) && !when.After(now) && when.Equal(day.Add(135*time.Minute)) &&
		strconv.FormatInt(fire.GetVersion(), 10) == day.Format("20060102")
}
