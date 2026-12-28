package deviceclient

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
)

// ScopeHandlers 返回规则范围的两条 core 广播订阅。回调须并发安全且快速返回。
// wake 只安排后台追赶，不得直接提升目录水位；reset 在重连或慢消费者时使水位租约失效。
func ScopeHandlers(wake func(tenantID string, seq int64), reset func()) []broadcast.Handler {
	return []broadcast.Handler{
		&scopeHandler{subject: "dom.device.device.updated", wake: wake, reset: reset},
		&scopeHandler{subject: "dom.device.group.members_changed", wake: wake, reset: reset},
	}
}

type scopeHandler struct {
	subject string
	wake    func(string, int64)
	reset   func()
}

func (h *scopeHandler) Subject() string { return h.subject }
func (h *scopeHandler) Reset()          { h.reset() }

type scopeHint interface {
	proto.Message
	GetScopeSeq() int64
	GetChangedAt() *timestamppb.Timestamp
}

func (h *scopeHandler) Handle(_ context.Context, m *mq.Message) error {
	if m == nil || m.Subject != h.subject || len(m.Data) > 64<<10 || m.Source() != "/iot/device" || !validID(m.ID()) {
		return errors.New("deviceclient: 范围广播信封无效")
	}
	var hint scopeHint
	if h.subject == "dom.device.device.updated" {
		hint = &devicev1.DeviceUpdatedPayload{}
	} else {
		hint = &devicev1.GroupMembersChangedPayload{}
	}
	typ := strings.TrimPrefix(h.subject, "dom.")
	e, err := broadcast.DecodeDomainEvent(m, "iot."+typ+".v1", hint)
	if err != nil {
		return err
	}
	if !validScopeEvent(e, m, typ) || hint.GetScopeSeq() <= 0 ||
		e.GetAggregateVersion() != hint.GetScopeSeq() || !hint.GetChangedAt().IsValid() {
		return errors.New("deviceclient: 范围广播身份或水位无效")
	}
	h.wake(e.GetTenantId(), hint.GetScopeSeq())
	return nil
}

func validScopeEvent(e *eventv1.DomainEvent, m *mq.Message, typ string) bool {
	return e.GetId() == m.ID() && e.GetSource() == "device" && e.GetType() == typ &&
		validID(e.GetTenantId()) && e.GetAggregateId() == e.GetTenantId() && e.GetAggregateType() == "device_scope" &&
		e.GetOccurTime().IsValid() && e.GetOccurTime().AsTime().Truncate(time.Millisecond).Equal(m.Time()) &&
		e.GetActor().GetType() != 0 && e.GetActor().GetId() != "" &&
		m.Header.Get(mq.HeaderMsgID) == m.ID() && m.Header.Get(mq.HeaderContentType) == mq.ContentTypeProto &&
		m.Header.Get(mq.HeaderSpecVersion) == mq.SpecVersion
}
