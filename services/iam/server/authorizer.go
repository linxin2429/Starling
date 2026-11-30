package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/data"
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

// newCallerAuthorizer 编译调用方白名单，并为登记的调用方与 unknown 预先输出调用各内部方法被拒的计数。
func newCallerAuthorizer(users *authz.Authorizer, callers map[string][]string, m *data.Metrics,
) (*callerAuthorizer, error) {
	sets := make(map[string]*authz.Set, len(callers))
	names := make([]string, 0, len(callers)+1)
	for svc, perms := range callers {
		set, err := authz.NewSet(perms...)
		if err != nil {
			return nil, fmt.Errorf("iam: internal.callers.%s: %w", svc, err)
		}
		sets[svc] = set
		names = append(names, svc)
	}
	m.InitInternalCallDenials(append(names, unknownCaller), internalMethods())
	return &callerAuthorizer{users: users, callers: sets, metrics: m}, nil
}

// unknownCaller 是未登记服务主体在 iot_iam_internal_calls_total 中的 caller 标签。
const unknownCaller = "unknown"

// internalMethods 返回 InternalService 全部方法的完整 gRPC 方法名。iam 中只有 InternalService 允许 SERVICE 主体
// （其他服务的方法在 principal_types 校验处即拒绝），所以服务主体经过本鉴权器的方法就是这些。
func internalMethods() []string {
	desc := iamv1.InternalService_ServiceDesc
	methods := make([]string, 0, len(desc.Methods))
	for _, md := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+md.MethodName)
	}
	return methods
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
		caller = unknownCaller
	}
	if known && set.AllowsCode(permission) {
		a.metrics.InternalCall(caller, method, "allowed")
		return nil
	}
	a.metrics.InternalCall(caller, method, "denied")
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用方无权调用该内部接口").
		WithMetadata("permission", permission)
}
