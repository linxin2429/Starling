package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
)

// callerAuthorizer 是 iam 的 grpcx.Authorizer（设计第 9.2 节）：USER / APP 主体委托给本地 authz.Authorizer
// （RoleProvider 直接调 biz，API-122）；SERVICE 主体按 internal.callers（服务名 → 允许的权限码）判定，
// 不采用 authz 的「无 Scopes 即放行」，并按调用方计数 iot_iam_internal_calls_total。
type callerAuthorizer struct {
	users   *authz.Authorizer
	callers map[string]*authz.Set
	metrics *data.Metrics
}

var _ grpcx.Authorizer = (*callerAuthorizer)(nil)

// newCallerAuthorizer 编译调用方白名单。
func newCallerAuthorizer(users *authz.Authorizer, callers map[string][]string, m *data.Metrics,
) (*callerAuthorizer, error) {
	sets := make(map[string]*authz.Set, len(callers))
	for svc, perms := range callers {
		set, err := authz.NewSet(perms...)
		if err != nil {
			return nil, fmt.Errorf("iam: internal.callers.%s: %w", svc, err)
		}
		sets[svc] = set
	}
	return &callerAuthorizer{users: users, callers: sets, metrics: m}, nil
}

// Authorize 实现 grpcx.Authorizer。
func (a *callerAuthorizer) Authorize(ctx context.Context, p *principal.Principal, permission string) error {
	if p.Type != principal.TypeService {
		return a.users.Authorize(ctx, p, permission)
	}
	method, _ := grpc.Method(ctx)
	set, known := a.callers[p.ID]
	caller := p.ID
	if !known {
		caller = "unknown"
	}
	if known && set.AllowsCode(permission) {
		a.metrics.InternalCall(caller, method, "allowed")
		return nil
	}
	a.metrics.InternalCall(caller, method, "denied")
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用方无权调用该内部接口").
		WithMetadata("permission", permission)
}
