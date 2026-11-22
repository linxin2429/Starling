package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// CallerResolver 由 context 中的认证主体构造 Caller（各子领域用例共用）：用户为令牌 roles 中现存角色的权限并集，
// 应用再按 scopes 收窄（EffectiveAppPermissions），padm 主体不读取角色（代租户主体的 roles 为空）。
type CallerResolver struct {
	tx          Transactor
	roles       RoleRepo
	departments DepartmentExpander
}

// NewCallerResolver 创建调用方解析器；departments 供 Caller 惰性展开「本部门及下级」。
func NewCallerResolver(tx Transactor, roles RoleRepo, departments DepartmentExpander) *CallerResolver {
	return &CallerResolver{tx: tx, roles: roles, departments: departments}
}

// Resolve 构造当前请求的调用方。没有主体返回 UNAUTHENTICATED；角色在只读快照中读取，已删除的角色不贡献权限。
func (r *CallerResolver) Resolve(ctx context.Context) (*Caller, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	if (p.Type == principal.TypeUser && p.PlatformAdmin) || len(p.Roles) == 0 {
		return NewCaller(p, nil, r.departments)
	}
	tenantID, err := uuid.Parse(p.TenantID)
	if err != nil {
		return nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	var perms []string
	err = r.tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		roles, err := r.roles.GetRolesByCodes(ctx, tenantID, p.Roles)
		if err != nil {
			return err
		}
		perms = perms[:0]
		for _, role := range roles {
			perms = append(perms, role.Permissions...)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if p.Type == principal.TypeApp {
		if perms, err = EffectiveAppPermissions(perms, p.Scopes); err != nil {
			return nil, err
		}
	}
	return NewCaller(p, perms, r.departments)
}
