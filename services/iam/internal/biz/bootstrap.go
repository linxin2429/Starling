package biz

import (
	"context"
	"errors"
	"fmt"
	"net/netip"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 本文件实现 iam bootstrap（设计文档第 4、6.6 节）：只在平台租户不存在时创建平台租户与超级管理员，经与 CreateTenant
// 共用的建租户编排在单个事务内写入；平台租户已存在时不读取任何创建参数、不修改任何数据（发布流程重跑以 0 结束）。

// 运维子命令的 system 操作者名称（PG-15 的 system:<name>）。
const (
	// ActorBootstrap 是 iam bootstrap 的操作者。
	ActorBootstrap = "iam-bootstrap"
	// ActorSeed 是 iam seed demo 的操作者。
	ActorSeed = "iam-seed"
	// ActorCLI 是 iam user unlock 等 break-glass 运维的操作者。
	ActorCLI = "iam-cli"
)

// PasswordRuleDeploymentSecret 是 bootstrap 生产口令守卫未通过时 ErrPasswordPolicy 的 rule（errors.proto 注释登记）。
const PasswordRuleDeploymentSecret = "deployment_secret"

const (
	// platformPlanCode 是平台租户的内部套餐。
	platformPlanCode = "platform"
	// platformTenantName 是平台租户的显示名。
	platformTenantName = "平台租户"
)

// SystemContext 返回以 system:<name> 为调用主体（SERVICE）的 context：运维子命令据此写入 created_by、事件与审计的操作者
// （pkg/audit 在没有调用主体时报错）。
func SystemContext(ctx context.Context, name string) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeService, ID: name, Name: name})
}

// BootstrapInput 是创建平台租户所需的输入（只在平台租户不存在时由 prepare 提供）。
type BootstrapInput struct {
	// AdminUsername 为超级管理员的登录名。
	AdminUsername string
	// AdminDisplayName 为超级管理员的显示名。
	AdminDisplayName string
	// AdminPassword 为超级管理员的初始口令（首次登录必须修改）。
	AdminPassword string
	// LoginAllowlist 为平台租户的登录 IP 白名单。
	LoginAllowlist []netip.Prefix
	// PasswordGuard 为部署环境附加的口令检查（生产：pkg/conf.CheckSecrets + DenySHA256）；nil 表示不检查。
	// 失败时 Bootstrap 返回 ErrPasswordPolicy（rule = deployment_secret，cause 为守卫的错误）。
	PasswordGuard func(password string) error
}

// BootstrapResult 是 Bootstrap 的结果。
type BootstrapResult struct {
	// Created 为本次是否创建了平台租户。
	Created bool
	// TenantID 为平台租户 ID。
	TenantID uuid.UUID
	// AdminID 为超级管理员 ID；Created 为 false 时为零值。
	AdminID uuid.UUID
	// AdminUsername 为超级管理员的登录名；Created 为 false 时为空。
	AdminUsername string
}

// Bootstrap 只在平台租户不存在时创建平台租户与超级管理员（绑定 platform_super_admin，唯一产生平台超级管理员的路径）。
// prepare 只在确认平台租户不存在之后调用，返回创建所需的输入（读口令文件、解析白名单等），其错误原样返回；
// 平台租户已存在时不调用 prepare、不修改任何数据。并发创建时后到者复查平台租户，存在即视为已存在。
func (uc *TenantUsecase) Bootstrap(ctx context.Context, prepare func() (BootstrapInput, error),
) (*BootstrapResult, error) {
	ctx = SystemContext(ctx, ActorBootstrap)
	lookup := func() (*Tenant, error) { return uc.d.Tenants.GetTenant(ctx, PlatformTenantID) }
	switch t, err := lookup(); {
	case err == nil:
		return &BootstrapResult{TenantID: t.ID}, nil
	case !errors.Is(err, ErrTenantNotFound):
		return nil, err
	}
	in, err := prepare()
	if err != nil {
		return nil, err
	}
	adminIn, err := normalizeProvisionUser(TenantAdmin{
		Username: in.AdminUsername, DisplayName: in.AdminDisplayName, Password: in.AdminPassword,
	}, "admin")
	if err != nil {
		return nil, err
	}
	if in.PasswordGuard != nil {
		if gerr := in.PasswordGuard(adminIn.Password); gerr != nil {
			return nil, ErrPasswordPolicy.WithMetadata("rule", PasswordRuleDeploymentSecret).WithCause(gerr)
		}
	}
	plan, ok := uc.d.Catalog.Plan(platformPlanCode)
	if !ok {
		return nil, fmt.Errorf("平台目录缺少内部套餐 %s", platformPlanCode)
	}
	// 平台租户存完整取值：默认策略按平台边界钳制，加上白名单。
	policy := uc.d.Bounds.Effective(&uc.d.Bounds.Defaults, true)
	policy.LoginIPAllowlist = normalizeAllowlist(in.LoginAllowlist)
	if err := uc.d.Bounds.Validate(policy, true); err != nil {
		return nil, err
	}
	admin, err := uc.prepareUser(ctx, PlatformTenantID, adminIn, policy.Password, true)
	if err != nil {
		return nil, err
	}
	now := uc.d.Clock.Now()
	t := &Tenant{
		ID: PlatformTenantID, Code: PlatformTenantCode, DisplayName: platformTenantName, State: TenantActive,
		PlanCode: plan.Code, StorageTier: plan.DefaultStorageTier, IsPlatform: true, Revision: 1, CreatedAt: now,
		UpdatedAt: now,
	}
	_, err = uc.provision(ctx, tenantProvision{
		tenant: t, policy: policy, users: []provisionUser{{user: admin, template: TemplatePlatformSuperAdmin}},
	})
	if errors.Is(err, ErrTenantCodeDuplicated) {
		existing, rerr := recheckAfterConflict(err, lookup)
		if rerr != nil {
			return nil, rerr
		}
		return &BootstrapResult{TenantID: existing.ID}, nil
	}
	if err != nil {
		return nil, err
	}
	return &BootstrapResult{Created: true, TenantID: t.ID, AdminID: admin.ID, AdminUsername: admin.Username}, nil
}

// recheckAfterConflict 在建租户遇到编码唯一冲突（并发的另一次 bootstrap / seed 先提交）后复查租户：存在则返回该租户；
// 仍不存在返回原冲突错误；复查本身出错时同时返回两者（不吞错）。
func recheckAfterConflict(conflict error, lookup func() (*Tenant, error)) (*Tenant, error) {
	t, err := lookup()
	switch {
	case err == nil:
		return t, nil
	case errors.Is(err, ErrTenantNotFound):
		return nil, conflict
	default:
		return nil, errors.Join(conflict, err)
	}
}
