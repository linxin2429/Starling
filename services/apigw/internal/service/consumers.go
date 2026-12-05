package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 两个 durable 消费者的消息处理器（设计第 9 节）：经 mq.Route 按 ce-type 分发（未知类型 ErrSkip），解码 DomainEvent 并校验
// tenant_id 与 ce-tenant 一致，交给 biz；非法事件 mq.Permanent（转入 DLQ），过期的吊销事件 ErrSkip，其余错误退避重投。

// iam 领域事件的 ce-type 与 subject（MQ-29，iam 设计第 9 节）。
const (
	ceTypeRevoked        = "iot.iam.token.revoked.v1"
	ceTypeTenantCreated  = "iot.iam.tenant.created.v1"
	ceTypeTenantDisabled = "iot.iam.tenant.disabled.v1"
	ceTypeTenantEnabled  = "iot.iam.tenant.enabled.v1"
)

// RevocationSubjects 是 apigw-dom-token 的过滤 subject。
func RevocationSubjects() []string { return []string{mq.DomainSubject("iam", "token", "revoked")} }

// TenantStateSubjects 是 apigw-dom-tenant 的过滤 subject（含 tenant.created，D6）。
func TenantStateSubjects() []string {
	return []string{
		mq.DomainSubject("iam", "tenant", "created"), mq.DomainSubject("iam", "tenant", "disabled"),
		mq.DomainSubject("iam", "tenant", "enabled"),
	}
}

// RevocationHandler 返回 apigw-dom-token 的消息处理器。
func RevocationHandler(applier *biz.RevocationApplier) mq.Handler {
	return mq.Route(map[string]mq.Handler{
		ceTypeRevoked: func(ctx context.Context, d *mq.Delivery) error {
			var payload iamv1.TokenRevokedPayload
			ev, err := decodeDomainEvent(&d.Message, &payload)
			if err != nil {
				return mq.Permanent(applier.Reject(err))
			}
			rev := biz.Revocation{
				TenantID: ev.tenant, RefreshAllowed: payload.GetRefreshAllowed(),
				MinUserVersion: payload.GetMinUserVersion(), OccurTime: ev.occur,
			}
			if rev.UserID, err = uuid.Parse(payload.GetUserId()); err != nil {
				return mq.Permanent(applier.Reject(fmt.Errorf("user_id %q 非法: %w", payload.GetUserId(), err)))
			}
			for _, s := range payload.GetSessionIds() {
				sid, err := uuid.Parse(s)
				if err != nil {
					return mq.Permanent(applier.Reject(fmt.Errorf("session_id %q 非法: %w", s, err)))
				}
				rev.SessionIDs = append(rev.SessionIDs, sid)
			}
			return consumerResult(applier.Apply(ctx, rev))
		},
	})
}

// TenantStateHandler 返回 apigw-dom-tenant 的消息处理器：created 与 enabled 写「正常」，disabled 写「停用」，
// 版本取 aggregate_version（tenant.revision）。
func TenantStateHandler(states *biz.TenantStates) mq.Handler {
	// decode 为每条消息解码载荷并校验，返回事件中的租户状态。
	handle := func(decode func(m *mq.Message) (domainEvent, biz.TenantStatus, error)) mq.Handler {
		return func(ctx context.Context, d *mq.Delivery) error {
			ev, status, err := decode(&d.Message)
			if err != nil {
				return mq.Permanent(states.Reject(err))
			}
			return consumerResult(states.ApplyEvent(ctx, biz.TenantEvent{
				Record: biz.TenantRecord{
					TenantID: ev.tenant, Entry: biz.TenantEntry{Status: status, Version: ev.version},
				},
				OccurTime: ev.occur,
			}))
		}
	}
	stateChanged := func(wantDisabled bool) func(m *mq.Message) (domainEvent, biz.TenantStatus, error) {
		return func(m *mq.Message) (domainEvent, biz.TenantStatus, error) {
			var p iamv1.TenantStateChangedPayload
			ev, err := decodeDomainEvent(m, &p)
			if err == nil && p.GetDisabled() != wantDisabled {
				err = fmt.Errorf("事件 %s 的 disabled 为 %t", m.Type(), p.GetDisabled())
			}
			if wantDisabled {
				return ev, biz.TenantDisabled, err
			}
			return ev, biz.TenantActive, err
		}
	}
	return mq.Route(map[string]mq.Handler{
		ceTypeTenantCreated: handle(func(m *mq.Message) (domainEvent, biz.TenantStatus, error) {
			var p iamv1.TenantCreatedPayload
			ev, err := decodeDomainEvent(m, &p)
			return ev, biz.TenantActive, err
		}),
		ceTypeTenantDisabled: handle(stateChanged(true)),
		ceTypeTenantEnabled:  handle(stateChanged(false)),
	})
}

// consumerResult 把 biz 的结果映射为 mq 的确认语义。
func consumerResult(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, biz.ErrEventExpired):
		return mq.ErrSkip
	case errors.Is(err, biz.ErrInvalidEvent):
		return mq.Permanent(err)
	default:
		return err
	}
}

// domainEvent 是解码后的 DomainEvent 公共字段。
type domainEvent struct {
	tenant  uuid.UUID
	version int64
	occur   time.Time
}

// decodeDomainEvent 解码 DomainEvent 并把 payload 解到 payload：tenant_id 必须非空且等于 ce-tenant，occur_time 必须合法。
func decodeDomainEvent(m *mq.Message, payload proto.Message) (domainEvent, error) {
	var de eventv1.DomainEvent
	if err := m.Unmarshal(&de); err != nil {
		return domainEvent{}, fmt.Errorf("解码 DomainEvent: %w", err)
	}
	tenant, err := uuid.Parse(de.GetTenantId())
	if err != nil || tenant == uuid.Nil {
		return domainEvent{}, fmt.Errorf("tenant_id %q 非法", de.GetTenantId())
	}
	if ce := m.Tenant(); ce != tenant {
		return domainEvent{}, fmt.Errorf("tenant_id %s 与 ce-tenant %s 不一致", tenant, ce)
	}
	if err := de.GetOccurTime().CheckValid(); err != nil {
		return domainEvent{}, fmt.Errorf("occur_time 非法: %w", err)
	}
	if de.GetPayload() == nil {
		return domainEvent{}, errors.New("缺少 payload")
	}
	if err := de.GetPayload().UnmarshalTo(payload); err != nil {
		return domainEvent{}, fmt.Errorf("解码 payload: %w", err)
	}
	return domainEvent{tenant: tenant, version: de.GetAggregateVersion(), occur: de.GetOccurTime().AsTime()}, nil
}
