package service

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
	"github.com/linxin2429/Starling/services/notify/internal/service/dispatch"
)

// 生成的默认实现位于第二层，使派发端口的四个真实方法优先。
type internalBase struct {
	v1.UnimplementedInternalServiceServer
}

// Internal 的来源服务只能检查已知修订、反查或按原动作补偿。隔离出口仅有派发四方法。
type Internal struct {
	internalBase
	*dispatch.Server
	system *biz.System
}

// NewInternal 创建仅注册到内部 gRPC 的通知服务。
func NewInternal(system *biz.System, server *dispatch.Server) *Internal {
	return &Internal{Server: server, system: system}
}

var _ v1.InternalServiceServer = (*Internal)(nil)

func sourceActor(ctx context.Context, tenant string) (biz.Actor, string, error) {
	p, ok := principal.From(ctx)
	if !ok || !p.IsService() || p.TenantID != "" || p.IssuedBy != p.ID || (p.ID != "rule" && p.ID != "alarm") {
		return biz.Actor{}, "", biz.ErrDenied
	}
	id, err := objectID(tenant)
	if err != nil {
		return biz.Actor{}, "", err
	}
	return biz.Actor{TenantID: id}, strings.ToUpper(p.ID), nil
}

// GetRoute 返回路由强校验后的使用约束，不包含分支、目标或凭据。
func (s *Internal) GetRoute(ctx context.Context, in *v1.GetRouteRequest) (*v1.GetRouteResponse, error) {
	actor, issuer, err := sourceActor(ctx, in.GetTenantId())
	if err != nil {
		return nil, err
	}
	id, err := objectID(in.GetRouteId())
	if err != nil {
		return nil, err
	}
	r, err := s.system.RouteSnapshot(ctx, actor.TenantID, biz.Reference{
		ID:      id,
		Version: in.GetRouteRevision(),
	}, issuer)
	if err != nil {
		return nil, err
	}
	return &v1.GetRouteResponse{
		Enabled: r.State == biz.Published, Sources: convert(r.Definition.Sources, sourceType),
		Category:  categoryType(r.Definition.Category),
		Variables: convert(r.Approval.Variables, variableView), MaxAge: durationpb.New(r.Definition.MaxAge),
		DeliveryCapable: r.Approval.DeliveryCapable, Digest: r.Digest, RouteId: r.ID.
					String(), RouteRevision: r.Version,
	}, nil
}

func actionKey(notification, action string) (uuid.UUID, uuid.UUID, error) {
	id, err := objectID(notification)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	aid, err := objectID(action)
	return id, aid, err
}

// GetNotificationResult 按租户、签发来源与完整动作键读取聚合状态。
func (s *Internal) GetNotificationResult(ctx context.Context,
	in *v1.GetNotificationResultRequest,
) (*v1.DeliveryChanged, error) {
	actor, issuer, err := sourceActor(ctx, in.GetTenantId())
	if err != nil {
		return nil, err
	}
	id, action, err := actionKey(in.GetNotificationId(), in.GetActionId())
	if err != nil {
		return nil, err
	}
	n, err := s.system.Result(ctx, actor.TenantID, id, action, issuer)
	if err != nil {
		return nil, err
	}
	return mapping.Result(n)
}

// RetryNotification 只允许原始来源使用当前通知修订申请已确定未受理的补偿。
func (s *Internal) RetryNotification(ctx context.Context,
	in *v1.RetryNotificationRequest,
) (*v1.DeliveryChanged, error) {
	actor, issuer, err := sourceActor(ctx, in.GetTenantId())
	if err != nil {
		return nil, err
	}
	id, action, err := actionKey(in.GetNotificationId(), in.GetActionId())
	if err != nil {
		return nil, err
	}
	call, err := callFor(s.system, actor, issuer, v1.InternalService_RetryNotification_FullMethodName, in)
	if err != nil {
		return nil, err
	}
	n, err := s.system.Retry(ctx, &call, id, action, in.GetExpectedRevision())
	if err != nil {
		return nil, err
	}
	return mapping.Result(n)
}
