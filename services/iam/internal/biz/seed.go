package biz

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// 本文件实现 iam seed demo（设计文档第 4 节）：为本地与 e2e 环境创建演示租户与两个演示用户（只在非生产执行，
// 由 server 拒绝生产环境）。经与 CreateTenant 共用的建租户编排在单个事务内写入；编码 demo 已存在时不修改任何数据。

// DemoTenantCode 是演示租户的编码。
const DemoTenantCode = "demo"

const (
	// demoPlanCode 是演示租户的套餐（含 open_api，供 AK/SK 演示）。
	demoPlanCode = "standard"
	// templateTenantViewer 是演示只读用户绑定的内置角色模板。
	templateTenantViewer = "tenant_viewer"
)

// SeedResult 是 SeedDemo 的结果。
type SeedResult struct {
	// Created 为本次是否创建了演示租户。
	Created bool
	// TenantID 为演示租户 ID。
	TenantID uuid.UUID
}

// SeedDemo 创建演示租户 demo（标准版、默认安全策略）与用户 admin（tenant_admin）、viewer（tenant_viewer）；password 为
// 两个演示用户共用的口令，按普通租户默认口令策略校验，不要求首次登录改密。编码 demo 已存在时不修改任何数据；
// 并发创建时后到者复查编码 demo，存在即视为已存在。
func (uc *TenantUsecase) SeedDemo(ctx context.Context, password string) (*SeedResult, error) {
	return uc.seedDemo(ctx, password, DemoTenantCode, uuid.Nil)
}

// SeedDemoAt 为依赖租户白名单的非生产功能测试创建独立演示租户。禁止覆盖默认 demo 和平台租户。
func (uc *TenantUsecase) SeedDemoAt(ctx context.Context, password, code, tenantID string) (*SeedResult, error) {
	if code == DemoTenantCode || code == PlatformTenantCode || !tenantCodePattern.MatchString(code) {
		return nil, InvalidField("tenant_code", "请为测试租户指定独立编码")
	}
	id, err := uuid.Parse(tenantID)
	if err != nil || id.String() != tenantID || id.Version() != 7 ||
		id.Variant() != uuid.RFC4122 || id == PlatformTenantID {
		return nil, InvalidField("tenant_id", "需要非平台 UUIDv7")
	}
	return uc.seedDemo(ctx, password, code, id)
}

func seedExisting(existing *Tenant, id uuid.UUID) (*SeedResult, error) {
	if id != uuid.Nil && existing.ID != id {
		return nil, ErrTenantCodeDuplicated.WithMetadata("code", existing.Code)
	}
	return &SeedResult{TenantID: existing.ID}, nil
}

func (uc *TenantUsecase) seedDemo(ctx context.Context, password, code string, id uuid.UUID) (*SeedResult, error) {
	ctx = SystemContext(ctx, ActorSeed)
	lookup := func() (*Tenant, error) { return uc.d.Tenants.GetTenantByCode(ctx, code) }
	switch t, err := lookup(); {
	case err == nil:
		return seedExisting(t, id)
	case !errors.Is(err, ErrTenantNotFound):
		return nil, err
	}
	plan, ok := uc.d.Catalog.Plan(demoPlanCode)
	if !ok {
		return nil, fmt.Errorf("平台目录缺少套餐 %s", demoPlanCode)
	}
	now := uc.d.Clock.Now()
	tenantID := id
	if tenantID == uuid.Nil {
		tenantID = uc.d.IDs.New()
	}
	t := &Tenant{
		ID: tenantID, Code: code, DisplayName: "演示租户", State: TenantActive, PlanCode: plan.Code,
		StorageTier: plan.DefaultStorageTier, Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	policy := uc.d.Bounds.Defaults
	pwPolicy := uc.d.Bounds.Effective(&policy, false).Password
	demoUsers := []struct {
		field, template string
		in              TenantAdmin
	}{
		{"admin", TemplateTenantAdmin, TenantAdmin{Username: "admin", DisplayName: "演示管理员", Password: password}},
		{"viewer", templateTenantViewer, TenantAdmin{Username: "viewer", DisplayName: "演示只读用户", Password: password}},
	}
	users := make([]provisionUser, 0, len(demoUsers))
	for _, du := range demoUsers {
		in, err := normalizeProvisionUser(du.in, du.field)
		if err != nil {
			return nil, err
		}
		u, err := uc.prepareUser(ctx, t.ID, in, pwPolicy, false)
		if err != nil {
			return nil, err
		}
		users = append(users, provisionUser{user: u, template: du.template})
	}
	_, err := uc.provision(ctx, tenantProvision{tenant: t, policy: policy, users: users})
	if errors.Is(err, ErrTenantCodeDuplicated) {
		existing, rerr := recheckAfterConflict(err, lookup)
		if rerr != nil {
			return nil, rerr
		}
		return seedExisting(existing, id)
	}
	if err != nil {
		return nil, err
	}
	return &SeedResult{Created: true, TenantID: t.ID}, nil
}
