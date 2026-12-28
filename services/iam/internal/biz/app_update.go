package biz

import (
	"context"
	"net/netip"
	"slices"

	"github.com/google/uuid"
)

// 本文件实现 UpdateApp（设计文档第 5.3、9.4 节，T5）：修改前与修改后的应用都须被调用方覆盖（目标可管理性）。

// appUpdateSpec 是校验与规范化后的 UpdateApp 输入。
type appUpdateSpec struct {
	in AppUpdate
	// allowlist 为解析后的白名单；nil 表示掩码不含 ip_allowlist。
	allowlist *[]netip.Prefix
}

// appUpdateRefs 是 UpdateApp 在应用行之前锁定的引用。
type appUpdateRefs struct {
	// roles 为新的角色（掩码含 roles 时）。
	roles []*Role
	// owner 为新的负责人（掩码含 owner 且其可用时）。
	owner *User
	// ownerRejected 为新负责人的业务结论（不存在、不可见、不是 active），只在实际移交时返回。
	ownerRejected error
}

// appUpdatePlan 是相对修改前应用的实际变化。
type appUpdatePlan struct {
	before  *appState
	patch   AppPatch
	changed []string
	// roles 为修改后的角色；rolesChanged 为角色集合是否变化，added 为新增的角色。
	roles        []*Role
	rolesChanged bool
	added        []*Role
	// owner 为修改后的负责人（移交时为新负责人）；ownerChanged 为是否移交。
	owner        *User
	ownerChanged bool
}

// validateUpdate 校验并规范化 UpdateApp 的输入（纯校验）：掩码中的显示名不得为空白、角色与负责人不得为空，
// scopes、白名单与限流按创建时的规则校验。
func validateUpdate(in AppUpdate) (appUpdateSpec, error) {
	spec := appUpdateSpec{in: in}
	if in.DisplayName != nil {
		if err := validateAppDisplayName(*in.DisplayName); err != nil {
			return appUpdateSpec{}, err
		}
	}
	if in.RoleIDs != nil {
		if len(*in.RoleIDs) == 0 {
			return appUpdateSpec{}, InvalidField("app.roles", "不能为空")
		}
		ids := sortedUnique(*in.RoleIDs)
		spec.in.RoleIDs = &ids
	}
	if in.Scopes != nil {
		scopes, err := normalizeAppScopes(*in.Scopes)
		if err != nil {
			return appUpdateSpec{}, err
		}
		scopes = nilIfEmpty(scopes)
		spec.in.Scopes = &scopes
	}
	if in.IPAllowlist != nil {
		allowlist, err := ParseAppAllowlist(*in.IPAllowlist)
		if err != nil {
			return appUpdateSpec{}, err
		}
		allowlist = nilIfEmpty(allowlist)
		spec.allowlist = &allowlist
	}
	if in.SetRateLimit {
		if err := validateAppRateLimit(in.RateLimit); err != nil {
			return appUpdateSpec{}, err
		}
	}
	if in.OwnerID != nil && *in.OwnerID == uuid.Nil {
		return appUpdateSpec{}, InvalidField("app.owner", "不能为空")
	}
	return spec, nil
}

// Update 修改应用（UpdateApp）。判定顺序：引用（新角色、新负责人）→ 可见性与修改前全量可管理 → etag → 无变化直接返回
// → 新增角色与 scopes 的可授予性 → 修改后全量可管理 → 写入。只有角色变化时也递增 revision（etag 随角色变化）。
// 有实际变化时发布 app.changed（列出全部 AK）并审计 app.updated。
func (uc *AppUsecase) Update(ctx context.Context, in AppUpdate) (*AppView, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	spec, err := validateUpdate(in)
	if err != nil {
		return nil, err
	}
	var out *AppView
	err = uc.d.Tx.InTx(ctx, c.TenantID(), func(ctx context.Context) error {
		refs, err := uc.lockUpdateRefs(ctx, c, spec)
		if err != nil {
			return err
		}
		plan, err := uc.planUpdate(ctx, c, spec, refs)
		if err != nil {
			return err
		}
		if len(plan.changed) == 0 {
			out = plan.before.view()
			return nil
		}
		after, err := uc.checkUpdate(ctx, c, plan)
		if err != nil {
			return err
		}
		out, err = uc.applyUpdate(ctx, plan, after)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// lockUpdateRefs 按锁顺序锁定 UpdateApp 引用的行：掩码含 roles、scopes 或 owner 时先 LockTenant（「负责人移交 × 角色数据范围」
// 与 UpdateRole、调部门、禁用 / 删除用户串行）→ 新角色 FOR KEY SHARE → 新负责人 FOR SHARE。新负责人的业务结论暂存，
// 读出应用后只在实际移交时返回（不先于 APP_NOT_FOUND 泄露，负责人未变化时也不因其状态误拒）。
func (uc *AppUsecase) lockUpdateRefs(ctx context.Context, c *Caller, spec appUpdateSpec) (appUpdateRefs, error) {
	in, tid := spec.in, c.TenantID()
	var refs appUpdateRefs
	if in.RoleIDs == nil && in.OwnerID == nil && in.Scopes == nil {
		return refs, nil
	}
	if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
		return refs, err
	}
	if in.RoleIDs != nil {
		roles, err := uc.lockAppRoles(ctx, tid, *in.RoleIDs)
		if err != nil {
			return refs, err
		}
		refs.roles = roles
	}
	if in.OwnerID != nil {
		owner, rejected, err := uc.lockOwner(ctx, c, *in.OwnerID)
		if err != nil {
			return refs, err
		}
		refs.owner, refs.ownerRejected = owner, rejected
	}
	return refs, nil
}

// planUpdate 锁定应用行、读取修改前的全貌并判定全量可管理性与 etag，再计算实际变化。
func (uc *AppUsecase) planUpdate(ctx context.Context, c *Caller, spec appUpdateSpec, refs appUpdateRefs,
) (*appUpdatePlan, error) {
	before, err := uc.lockManagedApp(ctx, c, spec.in.ID, ManageFull)
	if err != nil {
		return nil, err
	}
	if err := checkRevision(spec.in.ExpectedRevision, before.app.Revision); err != nil {
		return nil, err
	}
	plan := &appUpdatePlan{before: before, roles: before.roles, owner: before.owner}
	diffAppFields(plan, spec)
	plan.diffRoles(spec.in.RoleIDs, refs.roles)
	if spec.in.OwnerID != nil && *spec.in.OwnerID != before.app.OwnerUserID {
		if refs.ownerRejected != nil {
			return nil, refs.ownerRejected
		}
		plan.patch.OwnerUserID = spec.in.OwnerID
		plan.owner, plan.ownerChanged = refs.owner, true
		plan.changed = append(plan.changed, "owner")
	}
	slices.Sort(plan.changed)
	return plan, nil
}

// diffAppFields 计算应用行字段（显示名、描述、scopes、白名单、限流）的变化。
func diffAppFields(plan *appUpdatePlan, spec appUpdateSpec) {
	cur, in := plan.before.app, spec.in
	if in.DisplayName != nil && *in.DisplayName != cur.DisplayName {
		plan.patch.DisplayName = in.DisplayName
		plan.changed = append(plan.changed, "display_name")
	}
	if in.Description != nil && *in.Description != cur.Description {
		plan.patch.Description = in.Description
		plan.changed = append(plan.changed, "description")
	}
	if in.Scopes != nil && !slices.Equal(*in.Scopes, cur.Scopes) {
		plan.patch.Scopes = in.Scopes
		plan.changed = append(plan.changed, "scopes")
	}
	if spec.allowlist != nil && !slices.Equal(*spec.allowlist, cur.IPAllowlist) {
		plan.patch.IPAllowlist = spec.allowlist
		plan.changed = append(plan.changed, "ip_allowlist")
	}
	if in.SetRateLimit && !rateLimitEqual(in.RateLimit, cur.RateLimit) {
		plan.patch.SetRateLimit, plan.patch.RateLimit = true, in.RateLimit
		plan.changed = append(plan.changed, "rate_limit")
	}
}

// rateLimitEqual 比较两个限流参数（nil 表示使用默认值）。
func rateLimitEqual(a, b *AppRateLimit) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// diffRoles 计算角色集合的变化：ids 为新的角色 ID（升序，nil 表示掩码不含 roles），roles 为其锁定读出的角色。
func (p *appUpdatePlan) diffRoles(ids *[]uuid.UUID, roles []*Role) {
	if ids == nil || slices.Equal(*ids, p.before.roleIDs()) {
		return
	}
	p.roles, p.rolesChanged = roles, true
	for _, r := range roles {
		if !containsRole(p.before.roles, r.ID) {
			p.added = append(p.added, r)
		}
	}
	p.changed = append(p.changed, "roles")
}

// checkUpdate 判定修改的可授予性与修改后的目标可管理性：新增角色按修改后的负责人部门判定（移除角色无需判定）；
// scopes 变化且非空时每个模式须被调用方覆盖；最后构造修改后的全貌并判定全量可管理（防止把应用改成调用方无法覆盖的
// 样子，例如清空 scopes 放宽有效权限、移交给调用方不可见部门的负责人）。返回修改后的全貌。
func (uc *AppUsecase) checkUpdate(ctx context.Context, c *Caller, plan *appUpdatePlan) (*appState, error) {
	after := &appState{app: plan.before.app.Clone(), roles: plan.roles, owner: plan.owner}
	applyAppPatch(after.app, plan.patch)
	if len(plan.added) > 0 {
		if err := uc.d.Grants.CheckAssignRoles(ctx, c, plan.added, after.ownerDepartmentID()); err != nil {
			return nil, err
		}
	}
	if plan.patch.Scopes != nil && len(*plan.patch.Scopes) > 0 {
		if err := uc.d.Grants.CheckPermissions(c, *plan.patch.Scopes); err != nil {
			return nil, err
		}
	}
	var err error
	after.home, after.custom = plan.before.home, plan.before.custom
	if plan.ownerChanged {
		if after.home, err = uc.states.home(ctx, after.app.TenantID, after.owner); err != nil {
			return nil, err
		}
	}
	if plan.rolesChanged {
		if after.custom, err = uc.states.customDepartments(ctx, after.app.TenantID, after.roles); err != nil {
			return nil, err
		}
	}
	t, err := after.target()
	if err != nil {
		return nil, err
	}
	if err := uc.d.Grants.CheckManageApp(ctx, c, t, ManageFull); err != nil {
		return nil, err
	}
	return after, nil
}

// applyAppPatch 把 patch 应用到 a（构造修改后的全貌）。
func applyAppPatch(a *App, p AppPatch) {
	if p.DisplayName != nil {
		a.DisplayName = *p.DisplayName
	}
	if p.Description != nil {
		a.Description = *p.Description
	}
	if p.Scopes != nil {
		a.Scopes = slices.Clone(*p.Scopes)
	}
	if p.IPAllowlist != nil {
		a.IPAllowlist = slices.Clone(*p.IPAllowlist)
	}
	if p.SetRateLimit {
		a.RateLimit = nil
		if p.RateLimit != nil {
			rl := *p.RateLimit
			a.RateLimit = &rl
		}
	}
	if p.OwnerUserID != nil {
		a.OwnerUserID = *p.OwnerUserID
	}
}

// applyUpdate 写入修改：应用行（只有角色变化时 patch 为空，只递增 revision 与更新时间）→ 角色绑定 → 发布 app.changed
// （列出全部 AK）→ 审计 app.updated。
func (uc *AppUsecase) applyUpdate(ctx context.Context, plan *appUpdatePlan, after *appState) (*AppView, error) {
	tid, id := plan.before.app.TenantID, plan.before.app.ID
	updated, err := uc.d.Apps.UpdateApp(ctx, tid, id, plan.patch)
	if err != nil {
		return nil, err
	}
	if plan.rolesChanged {
		if _, _, err := uc.d.Roles.ReplaceSubjectRoles(ctx, tid, SubjectApp, id, after.roleIDs()); err != nil {
			return nil, err
		}
	}
	if plan.interrupted() {
		if err := uc.d.Versions.invalidate(ctx, uc.d.Auditor, tid, EpochApp, id,
			"app_authorization_changed"); err != nil {
			return nil, err
		}
	}
	if err := uc.publishAppKeys(ctx, tid, id, AppUpdated); err != nil {
		return nil, err
	}
	view := &AppView{App: updated, RoleIDs: after.roleIDs()}
	err = uc.d.Auditor.Record(ctx, appAudit(tid, id, "updated", plan.before.view(), view, plan.changed))
	if err != nil {
		return nil, err
	}
	return view, nil
}
