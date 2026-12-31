package biz

import (
	"context"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// EpochKind 区分长期授权失效的最小范围。
type EpochKind string

const (
	// EpochTenant 仅在停用租户时由 MarkTenantDisabled 一并递增。
	EpochTenant EpochKind = "tenant"
	// EpochGrant 使整个租户的共享授权失效。
	EpochGrant EpochKind = "grant"
	// EpochUser 只撤回指定用户的长期授权。
	EpochUser EpochKind = "user"
	// EpochOwner 除用户外，也撤回该用户负责的全部应用授权。
	EpochOwner EpochKind = "owner"
	// EpochApp 只撤回指定应用的长期授权。
	EpochApp EpochKind = "app"
)

// EpochStep 为同事务中递增的授权代次，After 是数据库 RETURNING 的实际值。
type EpochStep struct {
	Kind  EpochKind
	ID    uuid.UUID
	After int64
}

// EpochAudit 只记录代次与受控的变化原因，不包含密码、令牌或密钥。
type EpochAudit struct {
	Kind   EpochKind
	Value  int64
	Reason string
}

func epochAudit(tenantID uuid.UUID, step EpochStep, reason string) AuditEntry {
	var kind, collection, field string
	switch step.Kind {
	case EpochTenant:
		kind, collection, field = "Tenant", "tenants", "tenant_epoch"
	case EpochGrant:
		kind, collection, field = "Tenant", "tenants", "grant_epoch"
	case EpochUser, EpochOwner:
		kind, collection, field = "User", "users", "principal_epoch"
	case EpochApp:
		kind, collection, field = "App", "apps", "principal_epoch"
	}
	return AuditEntry{
		TenantID: tenantID, Entity: "grant_epoch", Action: "advanced",
		ResourceType: "iam.iot/" + kind, ResourceName: collection + "/" + step.ID.String(),
		Old:           &EpochAudit{Kind: step.Kind, Value: step.After - 1},
		New:           &EpochAudit{Kind: step.Kind, Value: step.After, Reason: reason},
		ChangedFields: []string{field},
	}
}

// invalidate 与原授权变更、业务审计和失效广播同事务。所有者联动时为每个实际变化的主体单独记审计。
func (v *Versions) invalidate(ctx context.Context, auditor Auditor, tid uuid.UUID, kind EpochKind,
	id uuid.UUID, reason string,
) error {
	steps, err := v.repo.AdvanceEpochs(ctx, tid, kind, id)
	if err != nil {
		return err
	}
	if len(steps) == 0 || steps[0].ID != id || steps[0].After < 2 {
		return errorx.Internal(errorx.ReasonInternal, "授权代次未推进")
	}
	entries := make([]AuditEntry, len(steps))
	_, hasPrincipal := principal.From(ctx)
	for i, step := range steps {
		entries[i] = epochAudit(tid, step, reason)
		if !hasPrincipal {
			entries[i].Actor = SystemActor("iam")
		}
	}
	return auditor.Record(ctx, entries...)
}

// revokeOwner 在禁用或删除用户时一并收回本人和负责应用的授权。
// 没有会话时不能发送空 token.revoked，改用权限版本广播通知各副本撤回在途许可。
func (v *Versions) revokeOwner(ctx context.Context, auditor Auditor, tid, id uuid.UUID,
	reason TokenRevokeReason,
) error {
	ids, err := v.RevokeUserSessions(ctx, tid, id, reason, uuid.Nil)
	if err != nil {
		return err
	}
	if err := v.invalidate(ctx, auditor, tid, EpochOwner, id, reason.String()); err != nil {
		return err
	}
	if len(ids) == 0 {
		_, err = v.BumpPerm(ctx, tid, PermReasonGrantEpochChanged, nil)
	}
	return err
}

func (v *Versions) invalidateShared(ctx context.Context, auditor Auditor, tid uuid.UUID, reason string) error {
	return v.invalidate(ctx, auditor, tid, EpochGrant, tid, reason)
}

// permissionsReduced 用通配模式的覆盖关系比较，不把等价写法或单纯增加权限视为撤回。
func permissionsReduced(before, after []string) bool {
	old, err := authz.NewSet(before...)
	if err != nil {
		return true
	}
	next, err := authz.NewSet(after...)
	return err != nil || !next.CoversSet(old)
}

// 任何角色移除均撤回授权。只增加角色时，SELF 可能转为部门范围，或自定义部门被截断，
// 因此仅在原来已有 ALL 或只增加 SELF / ALL 时能保证旧范围未收窄。
func subjectRolesInterrupted(before, after []*Role) bool {
	old := make(map[uuid.UUID]bool, len(before))
	all := false
	for _, r := range before {
		old[r.ID] = true
		all = all || r.DataScope == DataScopeAll
	}
	uncertain := false
	for _, r := range after {
		if !old[r.ID] && r.DataScope != DataScopeSelf && r.DataScope != DataScopeAll {
			uncertain = true
		}
		delete(old, r.ID)
	}
	return len(old) > 0 || !all && uncertain && len(before) > 0
}

func roleInterrupted(old, updated *Role) bool {
	if permissionsReduced(old.Permissions, updated.Permissions) {
		return true
	}
	if updated.DataScope == DataScopeAll {
		return false
	}
	if updated.DataScope != old.DataScope {
		return true
	}
	if updated.DataScope != DataScopeCustom {
		return false
	}
	// 自定义部门总数受 50 个上限约束，加入部门也可能挤掉旧的可见部门。
	return !slices.Equal(old.CustomDepartmentIDs, updated.CustomDepartmentIDs)
}

func (p *appUpdatePlan) interrupted() bool {
	if p.ownerChanged || p.rolesChanged && subjectRolesInterrupted(p.before.roles, p.roles) {
		return true
	}
	if p.patch.Scopes == nil || len(*p.patch.Scopes) == 0 {
		return false
	}
	old := p.before.app.Scopes
	if len(old) == 0 {
		old = []string{authz.Wildcard}
	}
	return permissionsReduced(old, *p.patch.Scopes)
}

func tenantGrantReduced(c *Catalog, before, after *TenantView) bool {
	if after.Tenant.StorageTier < before.Tenant.StorageTier {
		return true
	}
	if slices.ContainsFunc(before.Features, func(f string) bool { return !slices.Contains(after.Features, f) }) {
		return true
	}
	if before.Tenant.PlanCode == after.Tenant.PlanCode {
		return false
	}
	old, ok := c.Plan(before.Tenant.PlanCode)
	next, known := c.Plan(after.Tenant.PlanCode)
	return !ok || !known || old.DefaultStorageTier > next.DefaultStorageTier
}
