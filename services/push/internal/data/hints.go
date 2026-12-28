package data

import (
	"strings"
	"time"
	"uuid"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// 数据库资源与新事件 ID 均使用小写、标准形态的 UUIDv7。
func hintID(s string) uuid.UUID {
	id, err := uuid.Parse(s)
	if err != nil || id.String() != s || id[6]>>4 != 7 || id[8]>>6 != 2 {
		return uuid.Nil()
	}
	return id
}

func validID(s string) bool {
	return hintID(s) != uuid.Nil()
}

// 发布者由 NATS ACL 限制。额外核对唯一头、逻辑来源与提交时刻，拒绝误投与重复头。
func validHintHeaders(m *mq.Message, service string, updated time.Time) bool {
	for _, k := range [...]string{
		mq.HeaderID, mq.HeaderType, mq.HeaderSource, mq.HeaderTime,
		mq.HeaderMsgID, mq.HeaderSpecVersion, mq.HeaderContentType,
	} {
		if len(m.Header[k]) != 1 {
			return false
		}
	}
	return validID(m.ID()) && m.Header[mq.HeaderMsgID][0] == m.ID() && m.Source() == mq.SourceOf(service) &&
		m.Header[mq.HeaderSpecVersion][0] == mq.SpecVersion &&
		m.Header[mq.HeaderContentType][0] == mq.ContentTypeProto &&
		!updated.IsZero() && m.Header[mq.HeaderTime][0] == updated.UTC().Format(mq.TimeLayout)
}

func validTask(k biz.TaskKind, u *eventv1.TaskUpdate) bool {
	collection, id, _ := strings.Cut(u.GetName(), "/")
	actor, creator, _ := strings.Cut(u.GetCreatedBy(), ":")
	return collection == k.Collection() && validID(id) && validID(creator) && (!k.OwnerOnly() || actor == "user")
}

func (r route) alarm(m *mq.Message) (decoded, string) {
	var u eventv1.AlarmUpdate
	if m.Type() != mq.CETypeAlarmUpdated || m.Unmarshal(&u) != nil || u.GetTenantId() != r.tenant ||
		protovalidate.Validate(&u) != nil || !validID(u.GetAlarmId()) ||
		!validHintHeaders(m, "alarm", u.GetUpdateTime().AsTime()) {
		return decoded{}, invalid
	}
	d := decoded{platform: u.GetPlatform(), platformTime: u.GetUpdateTime().AsTime()}
	var device string
	if !d.platform {
		id := hintID(u.GetDeviceId())
		if id == uuid.Nil() {
			return decoded{}, invalid
		}
		d.device = id
		device = "devices/" + id.String()
	}
	d.encode = func() (biz.Frame, error) {
		v := &pushv1.AlarmUpdate{
			Alarm: "alarms/" + u.GetAlarmId(), Revision: u.GetRevision(),
			Device: device, Platform: u.GetPlatform(), Change: pushv1.AlarmUpdate_Change(u.GetChange()),
			UpdateTime: u.GetUpdateTime(),
		}
		// SSE 和 WebSocket 共用一个 alarm 帧；平台标志不改变线路事件名。
		return encode(biz.Alarm, &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Alarm{Alarm: v}})
	}
	return d, ""
}

func (r route) inbox(m *mq.Message) (decoded, string) {
	var u eventv1.InboxUpdate
	if m.Type() != mq.CETypeInboxUpdated || m.Unmarshal(&u) != nil || u.GetTenantId() != r.tenant ||
		protovalidate.Validate(&u) != nil || !validID(u.GetInboxId()) ||
		!validHintHeaders(m, "notify", u.GetUpdateTime().AsTime()) {
		return decoded{}, invalid
	}
	recipient := hintID(u.GetUserId())
	if recipient == uuid.Nil() {
		return decoded{}, invalid
	}
	return decoded{
		recipient: recipient, platformTime: u.GetUpdateTime().AsTime(),
		encode: func() (biz.Frame, error) {
			v := &pushv1.InboxUpdate{
				InboxMessage: "inboxMessages/" + u.GetInboxId(), Revision: u.GetRevision(),
				Change: pushv1.InboxUpdate_Change(u.GetChange()), UpdateTime: u.GetUpdateTime(),
			}
			return encode(biz.Inbox, &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Inbox{Inbox: v}})
		},
	}, ""
}
