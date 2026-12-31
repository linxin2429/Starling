package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
)

// 本文件是建租户的共用编排（CreateTenant、iam bootstrap、iam seed demo，设计文档第 6.6 节）：口令哈希与 PII 加密
// 在事务外完成（PG-43，行 ID 预先生成），随后在新租户的单个事务内写入全部数据、发布事件并审计，任一步失败整体回滚
// （事务外为邮箱建立的 DEK 成为孤儿，由 iam dek rewrap 清理）。

// provisionUser 是建租户时一并创建的用户。
type provisionUser struct {
	// user 在事务外准备好（口令哈希、PII 密文、时间与操作者）。
	user *User
	// template 为绑定的内置角色模板编码。
	template string
}

// tenantProvision 是一次建租户的完整输入。
type tenantProvision struct {
	tenant *Tenant
	// policy 为写入 tenant_setting 的完整安全策略（不写 {}：Effective 不填充 MaxAge 等零值字段）。
	policy SecurityPolicy
	users  []provisionUser
}

// normalizeProvisionUser 校验建租户用户的登录名与口令必填，返回登录名已规范化（去空白、转小写）的输入。纯函数，
// 在编码预查与 prepareUser 之前执行；field 为错误的字段路径前缀（如 tenant.initial_admin）。
func normalizeProvisionUser(a TenantAdmin, field string) (TenantAdmin, error) {
	a.Username = strings.ToLower(strings.TrimSpace(a.Username))
	switch {
	case a.Username == "":
		return TenantAdmin{}, InvalidField(field+".username", "必填")
	case !usernamePattern.MatchString(a.Username):
		return TenantAdmin{}, InvalidField(field+".username", "格式非法")
	case a.Password == "":
		return TenantAdmin{}, InvalidField(field+".password", "必填")
	}
	return a, nil
}

// prepareUser 在事务外按 policy 校验并哈希口令、加密 PII（email 为空时不调用 KMS），返回待插入的用户。
// a 须已经 normalizeProvisionUser 校验与规范化。
func (uc *TenantUsecase) prepareUser(ctx context.Context, tenantID uuid.UUID, a TenantAdmin, policy PasswordPolicy,
	changeRequired bool,
) (*User, error) {
	change, err := uc.d.Passwords.Prepare(ctx, policy, a.Username, a.Password, "", nil, changeRequired)
	if err != nil {
		return nil, err
	}
	id := uc.d.IDs.New()
	var sealed SealedPII
	if email := normalizeEmail(a.Email); email != "" {
		if sealed, err = uc.d.Sealer.Seal(ctx, tenantID, id, UserPII{Email: email}); err != nil {
			return nil, fmt.Errorf("加密用户的个人信息: %w", err)
		}
	}
	now, actor := uc.d.Clock.Now(), CreatedBy(ctx)
	return &User{
		ID: id, TenantID: tenantID, Username: a.Username, DisplayName: a.DisplayName, PII: sealed, State: UserActive,
		PasswordHash: change.Hash, PasswordUpdatedAt: now, PasswordChangeRequired: change.ChangeRequired,
		PasswordHistory: change.History, AuthzVersion: 1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		CreatedBy: actor, UpdatedBy: actor,
	}, nil
}

// provision 在 InTx(新租户) 中依次写入租户行、设置行（完整安全策略）、内置角色（目录模板）、用户与角色绑定，
// 发布 tenant.created 与每个用户的 user.created，记录 tenant.created 与每个用户的 user.created 审计，返回租户视图。
func (uc *TenantUsecase) provision(ctx context.Context, p tenantProvision) (*TenantView, error) {
	t := p.tenant
	settingID := uc.d.IDs.New()
	users := make([]*User, len(p.users))
	for i := range p.users {
		users[i] = p.users[i].user
	}
	view, err := uc.view(t)
	if err != nil {
		return nil, err
	}
	err = uc.d.Tx.InTx(ctx, t.ID, func(ctx context.Context) error {
		if err := uc.d.Repo.InsertTenant(ctx, t); err != nil {
			return err
		}
		if err := uc.d.Repo.InsertTenantSetting(ctx, t.ID, settingID, &p.policy); err != nil {
			return err
		}
		if _, err := uc.d.Templates.ApplyTemplates(ctx, t.ID, t.IsPlatform); err != nil {
			return err
		}
		roles, err := uc.templateRoles(ctx, t.ID, p.users)
		if err != nil {
			return err
		}
		if err := uc.d.Users.InsertUsers(ctx, users); err != nil {
			return err
		}
		bindings := p.bindings(roles)
		if err := uc.d.Roles.InsertSubjectBindings(ctx, t.ID, SubjectUser, bindings); err != nil {
			return err
		}
		events := []Event{tenantEvent(t, TenantCreated{
			Code: t.Code, DisplayName: t.DisplayName, PlanCode: t.PlanCode, StorageTier: t.StorageTier,
			Features: view.Features,
		})}
		audits := []AuditEntry{tenantAudit(t.ID, "created", nil, view, nil)}
		for _, pu := range p.users {
			u := pu.user
			events = append(events, Event{
				TenantID: t.ID, AggregateID: u.ID.String(), AggregateVersion: u.Revision,
				Payload: UserCreated{UserID: u.ID, Username: u.Username, DisplayName: u.DisplayName},
			})
			audits = append(audits, userAudit(t.ID, u.ID, "created", nil, &UserView{
				User: u, RoleIDs: []uuid.UUID{roles[pu.template]},
				PlatformAdmin: pu.template == TemplatePlatformSuperAdmin,
			}, nil, nil))
		}
		if err := uc.d.Events.Publish(ctx, events...); err != nil {
			return err
		}
		return uc.d.Auditor.Record(ctx, audits...)
	})
	if err != nil {
		return nil, err
	}
	return view, nil
}

func (p tenantProvision) bindings(roles map[string]uuid.UUID) map[uuid.UUID][]uuid.UUID {
	bindings := make(map[uuid.UUID][]uuid.UUID, len(p.users))
	for _, pu := range p.users {
		bindings[pu.user.ID] = []uuid.UUID{roles[pu.template]}
	}
	return bindings
}

// templateRoles 返回刚写入的内置角色中各用户模板对应的角色 ID（模板编码 → 角色 ID）。找不到时说明目录与模板不一致，
// 返回内部错误（不伪装成业务错误）。
func (uc *TenantUsecase) templateRoles(ctx context.Context, tenantID uuid.UUID, users []provisionUser,
) (map[string]uuid.UUID, error) {
	codes := make([]string, 0, len(users))
	for _, pu := range users {
		codes = append(codes, pu.template)
	}
	slices.Sort(codes)
	codes = slices.Compact(codes)
	roles, err := uc.d.Roles.GetRolesByCodes(ctx, tenantID, codes)
	if err != nil {
		return nil, err
	}
	out := make(map[string]uuid.UUID, len(codes))
	for _, r := range roles {
		if r.TemplateCode == r.Code {
			out[r.Code] = r.ID
		}
	}
	for _, c := range codes {
		if _, ok := out[c]; !ok {
			return nil, fmt.Errorf("租户 %s 缺少内置角色 %s：平台目录与角色模板不一致", tenantID, c)
		}
	}
	return out, nil
}
