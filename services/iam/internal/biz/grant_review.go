package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// GrantPurpose 将资源权限和仅本人联系方式验证严格隔离。
type GrantPurpose int32

const (
	// ReviewPermissions 验证一组具体业务权限，不能传通配权限。
	ReviewPermissions GrantPurpose = 1
	// ReviewSelfAddress 只验证一个启用的直接用户，不授权任何业务操作。
	ReviewSelfAddress GrantPurpose = 2
)

// GrantEpochs 是冻结授权的三项代次。续用时必须全部匹配。
type GrantEpochs struct {
	Tenant, Principal, Grant int64
}

// GrantSubject 同时包含主体种类和 ID，不混淆用户和应用。
type GrantSubject struct {
	Type SubjectType
	ID   uuid.UUID
}

// GrantCheck 是批内独立的一项授权复核。
type GrantCheck struct {
	ID          uint32
	Subject     GrantSubject
	Purpose     GrantPurpose
	Permissions []string
	Expected    *GrantEpochs
	KeyID       uuid.UUID
	AppRevision int64
}

// GrantResult 仅在允许时带范围和当前主体版本。
type GrantResult struct {
	ID                                       uint32
	Purpose                                  GrantPurpose
	Allowed                                  bool
	PrincipalEpoch, UserVersion, AppRevision int64
	Scope                                    ComposedScope
	ExpireAt                                 *time.Time
}

// GrantReview 按请求顺序返回同一主库快照中的授权结论。
type GrantReview struct {
	TenantID                                                             uuid.UUID
	Enabled                                                              bool
	TenantEpoch, GrantEpoch, TenantRevision, PermVersion, OrgTreeVersion int64
	CheckedAt                                                            time.Time
	Results                                                              []GrantResult
}

// GrantIDs 为一次快照需要的主体和密钥 ID。
type GrantIDs struct {
	Users, Apps, Keys []uuid.UUID
	SelfOnly          bool
}

// GrantIdentity 只包含启用的用户、或应用及其有效负责人所需的最少授权字段。
type GrantIdentity struct {
	PrincipalEpoch, UserVersion, AppRevision int64
	DepartmentID                             uuid.UUID
	Roles                                    []*Role
	Scopes                                   []string
}

// GrantKey 是密钥归属和失效边界，无任何明文或密文。
type GrantKey struct {
	AppID    uuid.UUID
	ExpireAt *time.Time
}

// GrantMaterial 是授权判定需要的权威数据，禁止跨请求缓存。
type GrantMaterial struct {
	Identities  map[GrantSubject]*GrantIdentity
	Keys        map[uuid.UUID]GrantKey
	Departments map[uuid.UUID]*Department
}

// GrantReader 在调用方开启的单租户只读快照中批量读取授权。
type GrantReader interface {
	ReadGrants(ctx context.Context, tenantID uuid.UUID, ids GrantIDs) (*GrantMaterial, error)
}

// GrantReviewDeps 是强复核用例的依赖。
type GrantReviewDeps struct {
	Tx       Transactor
	Tenants  TenantReader
	Settings VersionRepo
	Reader   GrantReader
	Composer *DataScopeComposer
	Catalog  *Catalog
	Features *FeatureGate
	Clock    Clock
}

// GrantReviewer 只允许登记的内侧服务复核它负责的业务操作。
type GrantReviewer struct {
	d           GrantReviewDeps
	permissions map[string]map[string]bool
}

// NewGrantReviewer 从目录中筛选业务码。登记的依赖仍必须是租户可用的公开操作。
func NewGrantReviewer(d GrantReviewDeps) *GrantReviewer {
	r := &GrantReviewer{d: d, permissions: map[string]map[string]bool{}}
	menus := d.Catalog.Menus()
	for _, caller := range []string{"rule", "alarm", "notify", "data", "command"} {
		allowed := map[string]bool{}
		for i := range menus {
			m := &menus[i]
			if !m.PlatformOnly && m.Permission != "" && reviewablePermission(caller, m.Permission) {
				allowed[m.Permission] = true
			}
		}
		r.permissions[caller] = allowed
	}
	return r
}

// reviewablePermission 不接受通过邻接模块任意查询角色的权限，例如设备密钥、用户管理和审计日志。
func reviewablePermission(caller, code string) bool {
	module, _, _ := strings.Cut(code, ":")
	switch caller {
	case "rule":
		return module == "rule" || commandPermission(code) || sourcePermission(code) || slices.Contains([]string{
			"product:product:read", "product:topicClass:read", "command:command:read", "alarm:alarm:read",
			"alarm:alarmPolicy:publish", "alarm:alarmPolicy:read", "alarm:alarmPolicy:disable",
			"alarm:security:read", "data:messageLog:read", "data:deviceState:read",
		}, code)
	case "alarm":
		return module == "alarm" || sourcePermission(code)
	case "notify":
		return module == "notify" || slices.Contains([]string{
			"rule:rule:read", "rule:execution:read", "alarm:alarm:read", "alarm:security:read",
		}, code)
	case "command":
		return commandPermission(code)
	case "data":
		return code == "device:device:read" || slices.Contains([]string{
			"data:deviceState:read", "data:property:read", "data:statusLog:read", "data:eventLog:read",
			"data:rollupPolicy:create", "data:rollupPolicy:update", "data:rollupPolicy:read",
			"data:dataExportTask:create", "data:dataExportTask:cancel", "data:dataExportTask:read",
			"data:dataExportTask:generateDownloadUrl",
		}, code)
	default:
		return false
	}
}

func sourcePermission(code string) bool {
	return slices.Contains([]string{
		"device:device:read", "device:deviceGroup:read", "product:thingModel:read", "data:property:read",
		"data:eventLog:read", "data:statusLog:read", "notify:route:use", "rule:rule:publish",
	}, code)
}

func commandPermission(code string) bool {
	return slices.Contains([]string{
		"command:property:set", "command:service:invoke", "command:message:send", "device:device:read",
		"rule:rule:publish", "product:thingModel:read",
	}, code)
}

// internalCaller 再核对当前服务身份，拒绝代租户或者签发方与服务名不一致的主体。
func internalCaller(ctx context.Context, tenantID uuid.UUID) string {
	p, ok := principal.From(ctx)
	if !ok || !p.IsService() || p.PlatformAdmin || p.HomeTenantID != "" ||
		p.TenantID != "" && p.TenantID != tenantID.String() || p.IssuedBy != p.ID {
		return ""
	}
	return p.ID
}

func (r *GrantReviewer) validate(caller string, tid uuid.UUID, checks []GrantCheck) (GrantIDs, error) {
	var ids GrantIDs
	allowed := r.permissions[caller]
	if allowed == nil {
		return ids, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用方未获授权")
	}
	if tid == uuid.Nil || len(checks) < 1 || len(checks) > 100 {
		return ids, InvalidField("checks", "须为同一有效租户的 1 至 100 项复核")
	}
	var seen [101]bool
	for i := range checks {
		c := &checks[i]
		if c.ID < 1 || c.ID > 100 || seen[c.ID] || c.Subject.ID == uuid.Nil || !c.validIdentity() {
			return ids, InvalidField("checks", "主体、密钥、代次或检查编号无效")
		}
		seen[c.ID] = true
		if err := c.validatePermissions(caller, allowed, len(checks)); err != nil {
			return ids, err
		}
		if c.Subject.Type == SubjectApp {
			ids.Apps = append(ids.Apps, c.Subject.ID)
			ids.Keys = append(ids.Keys, c.KeyID)
		} else {
			ids.Users = append(ids.Users, c.Subject.ID)
		}
	}
	ids.SelfOnly = checks[0].Purpose == ReviewSelfAddress
	ids.Users = sortedUnique(ids.Users)
	ids.Apps = sortedUnique(ids.Apps)
	ids.Keys = sortedUnique(ids.Keys)
	return ids, nil
}

func (c *GrantCheck) validIdentity() bool {
	if e := c.Expected; e != nil && (e.Tenant <= 0 || e.Grant <= 0 || e.Principal <= 0) {
		return false
	}
	switch c.Subject.Type {
	case SubjectApp:
		return c.KeyID != uuid.Nil && c.AppRevision > 0
	case SubjectUser:
		return c.KeyID == uuid.Nil && c.AppRevision == 0
	default:
		return false
	}
}

func (c *GrantCheck) validatePermissions(caller string, allowed map[string]bool, n int) error {
	if c.Purpose == ReviewSelfAddress {
		if caller != "notify" || n != 1 || c.Subject.Type != SubjectUser || len(c.Permissions) != 0 {
			return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "禁止用于本人地址验证")
		}
		return nil
	}
	if c.Purpose != ReviewPermissions || len(c.Permissions) < 1 || len(c.Permissions) > 64 {
		return InvalidField("checks", "常规复核须提供 1 至 64 个业务权限码")
	}
	seen := make(map[string]bool, len(c.Permissions))
	for _, code := range c.Permissions {
		if seen[code] {
			return InvalidField("required_permissions", "权限码重复")
		}
		if !allowed[code] {
			return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权复核此业务权限")
		}
		seen[code] = true
	}
	return nil
}

// Review 开启单租户主库快照，按输入顺序返回每个检查项。整个批次失败时不返回部分结果。
func (r *GrantReviewer) Review(ctx context.Context, tid uuid.UUID, checks []GrantCheck) (*GrantReview, error) {
	ids, err := r.validate(internalCaller(ctx, tid), tid, checks)
	if err != nil {
		return nil, err
	}
	var out *GrantReview
	err = r.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		tenant, err := r.d.Tenants.GetTenant(ctx, tid)
		if err != nil {
			return err
		}
		setting, err := r.d.Settings.GetTenantSetting(ctx, tid)
		if err != nil {
			return err
		}
		if tenant == nil || setting == nil || tenant.ID != tid || setting.TenantID != tid ||
			tenant.TenantEpoch <= 0 || tenant.Revision <= 0 ||
			setting.GrantEpoch <= 0 || setting.PermVersion <= 0 || setting.OrgTreeVersion <= 0 {
			return errorx.Unavailable(errorx.ReasonUnavailable, "租户授权版本缺失")
		}
		out = &GrantReview{
			TenantID: tid, Enabled: tenant.Active(), TenantEpoch: tenant.TenantEpoch,
			GrantEpoch: setting.GrantEpoch, TenantRevision: tenant.Revision, PermVersion: setting.PermVersion,
			OrgTreeVersion: setting.OrgTreeVersion, Results: make([]GrantResult, len(checks)),
		}
		material, err := r.read(ctx, tenant, ids)
		if err != nil {
			return err
		}
		out.CheckedAt = r.d.Clock.Now().UTC()
		return out.evaluate(ctx, checks, material, r.d.Composer)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (r *GrantReviewer) read(ctx context.Context, tenant *Tenant, ids GrantIDs) (GrantMaterial, error) {
	if !tenant.Active() {
		return GrantMaterial{}, nil
	}
	if tenant.IsPlatform || tenant.ID == PlatformTenantID ||
		!slices.Contains(r.d.Features.TenantFeatures(tenant), FeatureOpenAPI) {
		ids.Apps, ids.Keys = nil, nil
	}
	if len(ids.Users)+len(ids.Apps) == 0 {
		return GrantMaterial{}, nil
	}
	m, err := r.d.Reader.ReadGrants(ctx, tenant.ID, ids)
	if err != nil {
		return GrantMaterial{}, err
	}
	if m == nil {
		return GrantMaterial{}, errorx.Unavailable(errorx.ReasonUnavailable, "授权快照缺失")
	}
	return *m, nil
}

type grantAccess struct {
	permissions, scopes *authz.Set
	scope               ComposedScope
}

func (b *GrantReview) evaluate(ctx context.Context, checks []GrantCheck, m GrantMaterial,
	composer *DataScopeComposer,
) error {
	access := make(map[GrantSubject]grantAccess)
	for i := range checks {
		c := &checks[i]
		result := GrantResult{ID: c.ID, Purpose: c.Purpose}
		b.Results[i] = result
		subject := m.Identities[c.Subject]
		if subject == nil || !b.matches(c, subject, m.Keys) {
			continue
		}
		if c.Purpose == ReviewSelfAddress {
			result.Scope = ComposedScope{Scope: DataScopeSelf}
		} else {
			a, ok := access[c.Subject]
			if !ok {
				var err error
				a, err = subject.compose(ctx, c.Subject, m.Departments, composer)
				if err != nil {
					return err
				}
				access[c.Subject] = a
			}
			if !a.allows(c.Permissions) {
				continue
			}
			result.Scope = a.scope
		}
		result.Allowed = true
		result.PrincipalEpoch = subject.PrincipalEpoch
		result.UserVersion = subject.UserVersion
		if c.Subject.Type == SubjectApp {
			result.AppRevision = subject.AppRevision
			result.ExpireAt = m.Keys[c.KeyID].ExpireAt
		}
		b.Results[i] = result
	}
	return nil
}

func (b *GrantReview) matches(c *GrantCheck, s *GrantIdentity, keys map[uuid.UUID]GrantKey) bool {
	if !b.Enabled || s.PrincipalEpoch <= 0 || s.UserVersion <= 0 {
		return false
	}
	if e := c.Expected; e != nil &&
		(e.Tenant != b.TenantEpoch || e.Grant != b.GrantEpoch || e.Principal != s.PrincipalEpoch) {
		return false
	}
	if c.Subject.Type == SubjectUser {
		return true
	}
	k, ok := keys[c.KeyID]
	return ok && s.AppRevision == c.AppRevision && k.AppID == c.Subject.ID &&
		(k.ExpireAt == nil || k.ExpireAt.After(b.CheckedAt))
}

func (s *GrantIdentity) compose(ctx context.Context, subject GrantSubject, departments map[uuid.UUID]*Department,
	composer *DataScopeComposer,
) (grantAccess, error) {
	var codes []string
	for _, role := range s.Roles {
		codes = append(codes, role.Permissions...)
	}
	perms, err := authz.NewSet(codes...)
	if err != nil {
		return grantAccess{}, fmt.Errorf("角色权限无效: %w", err)
	}
	a := grantAccess{permissions: perms}
	if subject.Type == SubjectApp && len(s.Scopes) > 0 {
		if a.scopes, err = authz.NewSet(s.Scopes...); err != nil {
			return grantAccess{}, fmt.Errorf("应用权限无效: %w", err)
		}
	}
	a.scope = composer.Compose(ctx, string(subject.Type)+":"+subject.ID.String(), DataScopeInput{
		Roles: roleScopeSpecs(s.Roles), Home: departments[s.DepartmentID], Departments: departments,
	})
	return a, nil
}

func (a grantAccess) allows(codes []string) bool {
	for _, code := range codes {
		if !a.permissions.AllowsCode(code) || a.scopes != nil && !a.scopes.AllowsCode(code) {
			return false
		}
	}
	return true
}
