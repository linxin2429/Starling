package authz

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"

	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 调用方白名单的判定结果与未登记调用方的名称（回调与指标的标签取值）。
const (
	// CallAllowed 表示服务主体被放行。
	CallAllowed = "allowed"
	// CallDenied 表示服务主体被拒绝。
	CallDenied = "denied"
	// UnknownCaller 是未登记的服务主体在回调中的 caller 取值。
	UnknownCaller = "unknown"
)

// CallObserver 接收服务主体调用内部方法的判定结果：caller 为登记的服务名或 UnknownCaller，
// method 为 gRPC 方法全名，result 为 CallAllowed 或 CallDenied。通常由服务的 iot_<svc>_internal_calls_total 计数实现。
type CallObserver func(caller, method, result string)

// CallerAuthorizer 是对外与内部方法并存的服务使用的 grpcx.Authorizer（服务间调用方白名单）：
//
//   - USER / APP 等非服务主体委托给 users（通常为 New(provider, WithStrictServiceScopes())）；
//   - SERVICE 主体按服务名 → 允许的权限码集合判定，未登记的服务一律拒绝，不采用 Authorizer 的「无 Scopes 即放行」。
//
// 服务主体的每次判定（放行与拒绝）都经 CallObserver 回调。CallerAuthorizer 只判定服务主体能否调用某个权限码，
// 「哪些方法允许服务主体」由各方法的 principal_types 声明保证（API-121）。
type CallerAuthorizer struct {
	users   *Authorizer
	callers map[string]*Set
	methods []string
	observe CallObserver
}

// NewCallerAuthorizer 编译调用方白名单：callers 为服务名 → 允许的权限码模式（可含通配，通常来自配置 internal.callers）；
// methods 为允许服务主体调用的内部方法全名（如 /iot.iam.v1.InternalService/ResolveAccessKey），供 Series 枚举。
// users、observe 不能为空，methods 不能为空，服务名不能为空或等于 UnknownCaller。
func NewCallerAuthorizer(users *Authorizer, callers map[string][]string, methods []string, observe CallObserver,
) (*CallerAuthorizer, error) {
	if users == nil || observe == nil {
		return nil, errors.New("authz: 调用方白名单需要用户授权器与结果回调")
	}
	if len(methods) == 0 {
		return nil, errors.New("authz: 调用方白名单需要至少一个内部方法")
	}
	sets := make(map[string]*Set, len(callers))
	for svc, perms := range callers {
		if svc == "" || svc == UnknownCaller {
			return nil, fmt.Errorf("authz: 调用方名 %q 非法", svc)
		}
		set, err := NewSet(perms...)
		if err != nil {
			return nil, fmt.Errorf("authz: 调用方 %s: %w", svc, err)
		}
		sets[svc] = set
	}
	return &CallerAuthorizer{users: users, callers: sets, methods: slices.Clone(methods), observe: observe}, nil
}

// Series 返回「已登记的调用方与 UnknownCaller」×「内部方法」的全部组合（调用方按名称排序），
// 供服务预先输出 result="denied" 的 0 值序列，使首次越权调用也能被 increase(...) > 0 捕获。
func (a *CallerAuthorizer) Series() iter.Seq2[string, string] {
	names := make([]string, 0, len(a.callers)+1)
	for svc := range a.callers {
		names = append(names, svc)
	}
	slices.Sort(names)
	names = append(names, UnknownCaller)
	return func(yield func(string, string) bool) {
		for _, caller := range names {
			for _, method := range a.methods {
				if !yield(caller, method) {
					return
				}
			}
		}
	}
}

// Authorize 实现 grpcx.Authorizer。
func (a *CallerAuthorizer) Authorize(ctx context.Context, p *principal.Principal, permission string) error {
	if p.Type != principal.TypeService {
		return a.users.Authorize(ctx, p, permission)
	}
	method, _ := grpc.Method(ctx)
	set, known := a.callers[p.ID]
	caller := p.ID
	if !known {
		caller = UnknownCaller
	}
	if known && set.AllowsCode(permission) {
		a.observe(caller, method, CallAllowed)
		return nil
	}
	a.observe(caller, method, CallDenied)
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用方无权调用该内部接口").
		WithMetadata("permission", permission)
}
