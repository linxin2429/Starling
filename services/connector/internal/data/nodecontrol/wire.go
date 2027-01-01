package nodecontrol

import (
	"strconv"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func parseID(s string) uuid.UUID {
	if len(s) != 36 {
		return uuid.Nil
	}
	id, err := idgen.Parse(s)
	if err != nil || id.String() != s {
		return uuid.Nil
	}
	return id
}

func optionalID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

// 控制消息没有重放路径，领域事件重放时 ce-id 保持原值，Nats-Msg-Id 使用 MQ-60 的后缀。
func validMessageID(m *mq.Message, domain bool) bool {
	msgID := m.ID()
	if replay, ok := m.Header[mq.HeaderReplay]; ok {
		n := m.Replay()
		if !domain || len(replay) != 1 || n <= 0 || strconv.Itoa(n) != replay[0] {
			return false
		}
		msgID += "-r" + replay[0]
	}
	return m.Header.Get(mq.HeaderMsgID) == msgID && parseID(m.ID()) != uuid.Nil
}

func validTenant(m *mq.Message, tenant string) bool {
	values, present := m.Header[mq.HeaderTenant]
	if tenant == "" {
		return !present
	}
	return len(values) == 1 && parseID(tenant) != uuid.Nil && values[0] == tenant
}

func validHeaders(m *mq.Message, ceType, source, tenant string, domain bool) bool {
	for _, key := range []string{
		mq.HeaderID, mq.HeaderType, mq.HeaderSource, mq.HeaderTime,
		mq.HeaderMsgID, mq.HeaderSpecVersion, mq.HeaderContentType,
	} {
		if len(m.Header[key]) != 1 {
			return false
		}
	}
	return m.Type() == ceType && m.Source() == mq.SourceOf(source) &&
		validTenant(m, tenant) && validMessageID(m, domain) && !m.Time().IsZero() &&
		m.Header.Get(mq.HeaderSpecVersion) == mq.SpecVersion &&
		m.Header.Get(mq.HeaderContentType) == mq.ContentTypeProto
}

func wireAction(action biz.Action) eventv1.NodeControlAction {
	switch action {
	case biz.KickSession:
		return eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_SESSION
	case biz.KickDevice:
		return eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_DEVICE
	case biz.KickTenant:
		return eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_TENANT
	case biz.KickCertificate:
		return eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_CERTIFICATE
	case biz.Drain:
		return eventv1.NodeControlAction_NODE_CONTROL_ACTION_DRAIN
	default:
		return eventv1.NodeControlAction_NODE_CONTROL_ACTION_UNSPECIFIED
	}
}

func wireOutcome(outcome biz.Outcome) eventv1.NodeControlOutcome {
	switch outcome {
	case biz.Done:
		return eventv1.NodeControlOutcome_NODE_CONTROL_OUTCOME_DONE
	case biz.NotFound:
		return eventv1.NodeControlOutcome_NODE_CONTROL_OUTCOME_NOT_FOUND
	default:
		return eventv1.NodeControlOutcome_NODE_CONTROL_OUTCOME_REJECTED
	}
}

func encode(req biz.Control, action eventv1.NodeControlAction, id uuid.UUID, from string) *eventv1.NodeControl {
	return &eventv1.NodeControl{
		Id: id.String(), Action: action, FromNode: from, TenantId: optionalID(req.TenantID),
		ClientId: req.ClientID, DeviceId: optionalID(req.DeviceID), Epoch: req.Epoch, Revision: req.Revision,
		Reason: req.Reason, FingerprintSha256: req.Fingerprint,
	}
}

// 除 proto 约束外，按动作核对字段组合。未携带 revision 的设备踢线只能来自管理员操作。
func validTarget(req *eventv1.NodeControl) bool {
	action := req.Action
	if action == wireAction(biz.Drain) {
		if req.TenantId != "" {
			return false
		}
	} else if parseID(req.TenantId) == uuid.Nil {
		return false
	}
	if action != wireAction(biz.KickSession) && (req.ClientId != "" || req.Epoch != 0) ||
		action != wireAction(biz.KickDevice) && req.Revision != 0 {
		return false
	}
	if action == wireAction(biz.KickDevice) || action == wireAction(biz.KickCertificate) {
		return parseID(req.DeviceId) != uuid.Nil
	}
	return req.DeviceId == ""
}

func validDeviceReason(req *eventv1.NodeControl) bool {
	switch req.Reason {
	case string(biz.Kicked):
		return req.Revision == 0
	case string(biz.Disabled), string(biz.AccessReset), string(biz.Deleted), string(biz.TopoRemoved):
		return req.Revision > 0
	default:
		return false
	}
}

func requestAction(req *eventv1.NodeControl) biz.Action {
	if protovalidate.Validate(req) != nil || parseID(req.Id) == uuid.Nil || !validTarget(req) {
		return ""
	}
	switch req.Action {
	case eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_SESSION:
		if req.Reason == string(biz.SessionTakenOver) {
			return biz.KickSession
		}
	case eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_DEVICE:
		if validDeviceReason(req) {
			return biz.KickDevice
		}
	case eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_TENANT:
		if req.Reason == string(biz.Suspended) {
			return biz.KickTenant
		}
	case eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_CERTIFICATE:
		if req.Reason == string(biz.CertificateRevoked) {
			return biz.KickCertificate
		}
	case eventv1.NodeControlAction_NODE_CONTROL_ACTION_DRAIN:
		if req.Reason == string(biz.NodeDrain) {
			return biz.Drain
		}
	default:
		return ""
	}
	return ""
}

func decode(msg *mq.Message, node string) (biz.Control, bool) {
	var req eventv1.NodeControl
	if msg.Subject != mq.NodeControlSubject(node) || msg.Unmarshal(&req) != nil || req.Id != msg.ID() ||
		!validHeaders(msg, mq.CETypeNodeControlRequested, service, req.TenantId, false) {
		return biz.Control{}, false
	}
	action := requestAction(&req)
	if action == "" {
		return biz.Control{}, false
	}
	return biz.Control{
		Action: action, ClientID: req.ClientId, DeviceID: parseID(req.DeviceId),
		TenantID: parseID(req.TenantId), Reason: req.Reason, Fingerprint: req.FingerprintSha256,
		Epoch: req.Epoch, Revision: req.Revision,
	}, true
}

func readResult(msg *mq.Message, sent *eventv1.NodeControl, node string) biz.Outcome {
	var result eventv1.NodeControlResult
	if msg == nil || msg.ID() == sent.Id ||
		!validHeaders(msg, mq.CETypeNodeControlCompleted, service, sent.TenantId, false) ||
		msg.Unmarshal(&result) != nil || protovalidate.Validate(&result) != nil ||
		result.Id != sent.Id || result.Node != node {
		return biz.Timeout
	}
	switch result.Outcome {
	case wireOutcome(biz.Done):
		return biz.Done
	case wireOutcome(biz.NotFound):
		return biz.NotFound
	default:
		return biz.Rejected
	}
}
