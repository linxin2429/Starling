package data

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// auditCEType 是业务审计记录的 ce-type（ADR-0028，全平台固定，与 pkg/audit.CEType 相同；apigw 不引入依赖 GORM 的 pkg/audit）。
const auditCEType = "iot.audit.record.created.v1"

// auditSource 是审计记录的 source（与 subject 第 2 段一致，iam-audit 校验）。
const auditSource = "apigw"

// ErrNATSNotConnected 表示 NATS 连接尚未建立（后台组件仍在退避重连）。
var ErrNATSNotConnected = errors.New("apigw: NATS 连接尚未建立")

// NATSConn 提供已建立的 NATS 连接（server 的共享连接组件实现）；尚未建立时 ok 为 false。
type NATSConn interface {
	Conn() (conn *mq.Conn, ok bool)
}

// AuditPublisher 实现 biz.AuditPublisher：把代租户审计记录转换为 iot.event.v1.AuditRecord，经 JetStream 同步发布到
// audit.apigw.delegation.access 并等待 PubAck（ce-id = Nats-Msg-Id = 记录 ID，ce-tenant = 目标租户，ADR-0032）。
type AuditPublisher struct {
	nats NATSConn
}

var _ biz.AuditPublisher = (*AuditPublisher)(nil)

// NewAuditPublisher 创建代租户审计发布器。
func NewAuditPublisher(nats NATSConn) (*AuditPublisher, error) {
	if nats == nil {
		return nil, errors.New("apigw: 代租户审计发布需要 NATS 连接")
	}
	return &AuditPublisher{nats: nats}, nil
}

// PublishDelegationAudit 实现 biz.AuditPublisher：超时由 ctx 决定（调用方取请求剩余截止时间与 nats.publish_timeout 的较小者）。
func (p *AuditPublisher) PublishDelegationAudit(ctx context.Context, rec biz.DelegationAuditRecord) error {
	conn, ok := p.nats.Conn()
	if !ok {
		return ErrNATSNotConnected
	}
	_, err := mq.NewPublisher(conn, mq.PublisherOptions{Service: auditSource}).Publish(ctx, mq.Event{
		Subject: mq.AuditSubject(auditSource, biz.DelegationAuditEntity, rec.Action),
		Type:    auditCEType,
		ID:      rec.ID,
		Tenant:  rec.TenantID,
		Time:    rec.OccurTime,
		Payload: auditRecordProto(rec),
	})
	if err != nil {
		return fmt.Errorf("发布代租户审计 %s: %w", rec.ID, err)
	}
	return nil
}

// auditRecordProto 把领域记录转换为消息体：操作者为用户主体，old_value / new_value 为空。
func auditRecordProto(rec biz.DelegationAuditRecord) *eventv1.AuditRecord {
	result := eventv1.AuditRecord_RESULT_SUCCEEDED
	if !rec.Succeeded {
		result = eventv1.AuditRecord_RESULT_FAILED
	}
	return &eventv1.AuditRecord{
		Id:            rec.ID.String(),
		Source:        auditSource,
		TenantId:      rec.TenantID.String(),
		Actor:         &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: rec.ActorID},
		ActorTenantId: rec.ActorTenantID,
		SessionId:     rec.SessionID,
		Method:        rec.Method,
		Permission:    rec.Permission,
		Action:        rec.Action,
		ResourceType:  rec.ResourceType,
		ResourceName:  rec.ResourceName,
		Result:        result,
		ErrorReason:   rec.ErrorReason,
		RequestId:     rec.RequestID,
		TraceId:       rec.TraceID,
		ClientIp:      rec.ClientIP,
		OccurTime:     timestamppb.New(rec.OccurTime),
	}
}
