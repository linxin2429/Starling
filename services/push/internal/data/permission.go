package data

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// Permissions 与广播处理器共用鉴权器。直接查版本时单独请求 iam，不复用缓存或在途加载。
type Permissions struct {
	Authorizer *authz.Authorizer
	Provider   authz.RoleProvider
}

// Allowed 逐项收集权限，无权的单项不影响其他功能。
func (p Permissions) Allowed(ctx context.Context, user *principal.Principal, codes []string) (map[string]bool, error) {
	allowed := make(map[string]bool, len(codes))
	for _, code := range codes {
		err := p.Authorizer.Authorize(ctx, user, code)
		switch {
		case err == nil:
			allowed[code] = true
		case errorx.ReasonOf(err) == errorx.ReasonPermissionDenied:
		case errorx.ReasonOf(err) == "TOKEN_REFRESH_REQUIRED":
			return nil, biz.ErrRefresh
		default:
			return nil, biz.ErrUnavailable.WithCause(err)
		}
	}
	return allowed, nil
}

// CurrentVersion 依次尝试角色，全部已删除时返回 ok 为 false。
func (p Permissions) CurrentVersion(ctx context.Context, tenant uuid.UUID, roles []string) (int64, bool, error) {
	tid := tenant.String()
	for _, role := range roles {
		g, err := p.Provider.RolePermissions(ctx, tid, role)
		if errorx.ReasonOf(err) == "ROLE_NOT_FOUND" {
			continue
		}
		if err != nil {
			return 0, false, fmt.Errorf("push: 核对权限版本: %w", err)
		}
		p.Authorizer.ObserveVersion(tid, g.Version)
		return g.Version, true, nil
	}
	return 0, false, nil
}

type permissionHandler struct {
	*iamclient.PermissionHandler
	signals biz.Signals
}

// Handle 先应用广播，再通知集线器。只有部门树变化时缓存处理器可能没有任何变更。
func (h permissionHandler) Handle(ctx context.Context, m *mq.Message) error {
	err := h.PermissionHandler.Handle(ctx, m)
	if err != nil && !errors.Is(err, broadcast.ErrIgnored) {
		return err
	}
	var payload iamv1.PermissionChangedPayload
	event, decodeErr := broadcast.DecodeDomainEvent(m, iamclient.TypePermissionChanged, &payload)
	if decodeErr != nil {
		return decodeErr
	}
	tenant, parseErr := uuid.Parse(event.GetTenantId())
	if parseErr != nil {
		return fmt.Errorf("push: 权限广播租户非法: %w", parseErr)
	}
	h.signals.PermissionChanged(tenant, payload.GetPermVersion(), payload.GetOrgTreeVersion())
	return err
}

// Reset 在清空鉴权器后要求全部会话核对版本与部门树。
func (h permissionHandler) Reset() {
	h.PermissionHandler.Reset()
	h.signals.PermissionReset()
}
