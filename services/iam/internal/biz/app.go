package biz

import (
	"context"
	"errors"
	"net/netip"
	"strconv"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现应用用例的公共部分、读取、创建与状态变更（设计文档第 5.3、7.4、8.2、9.4 节，T5）。
//
// 每个用例先由 CallerResolver 构造调用方、要求租户开通 open_api（平台租户一律不开放），再在该租户的事务内按全局锁顺序
// 执行（tenant_setting → 被引用的 role → iam_user → app / app_access_key）。创建、启停、删除、吊销密钥及修改角色、
// scopes 或负责人的操作先取租户级锁，与修改角色、停用或删除用户、调部门串行。其余应用写入以应用行串行。
// 按 ID 访问不可见的应用统一返回 APP_NOT_FOUND（BOLA）。

// auditEntityApp 是应用审计的实体（subject audit.iam.app.<action>）。
const auditEntityApp = "app"

// AppView 是用例返回的应用：应用行与当前角色（也作为审计值，service 注册编码）。
type AppView struct {
	App *App
	// RoleIDs 为绑定的角色（升序）。
	RoleIDs []uuid.UUID
}

// AppList 是 ListApps 的结果（Apps 可能比页大小多 1 条，由 service 截断）。
type AppList struct {
	Apps []*AppView
	// Total 为满足过滤条件与可见性约束的总数。
	Total int64
}

// AppCreate 是 CreateApp 的输入。
type AppCreate struct {
	DisplayName string
	Description string
	RoleIDs     []uuid.UUID
	Scopes      []string
	IPAllowlist []string
	RateLimit   *AppRateLimit
	// OwnerID 为 uuid.Nil 表示调用方本人（代租户时必须指定）。
	OwnerID uuid.UUID
}

// AppUpdate 是 UpdateApp 的输入：nil 表示掩码中没有该字段；SetRateLimit 为 true 表示掩码含 rate_limit。
type AppUpdate struct {
	ID uuid.UUID
	// ExpectedRevision 为期望的 revision（etag）；0 表示不校验。
	ExpectedRevision int64
	DisplayName      *string
	Description      *string
	RoleIDs          *[]uuid.UUID
	Scopes           *[]string
	IPAllowlist      *[]string
	SetRateLimit     bool
	// RateLimit 在 SetRateLimit 为 true 时整体替换，nil 表示清除（使用 apigw 默认值）。
	RateLimit *AppRateLimit
	OwnerID   *uuid.UUID
}

// AppDeps 是应用用例的依赖。
type AppDeps struct {
	Tx          Transactor
	Callers     *CallerResolver
	Grants      *GrantChecker
	Features    *FeatureGate
	Apps        AppRepo
	Keys        AccessKeyRepo
	Roles       RoleRepo
	Users       UserRepo
	Departments DepartmentRepo
	Versions    *Versions
	Events      EventPublisher
	Auditor     Auditor
	Sealer      SecretSealer
	Credentials CredentialGenerator
	Clock       Clock
	IDs         IDGenerator
}

// AppUsecase 实现 AppService 的全部用例。可并发使用。
type AppUsecase struct {
	d      AppDeps
	states appStateReader
}

// NewAppUsecase 创建应用用例。
func NewAppUsecase(d AppDeps) *AppUsecase {
	return &AppUsecase{d: d, states: appStateReader{roles: d.Roles, users: d.Users, departments: d.Departments}}
}

// requireOpenAPI 要求租户开通开放平台：平台租户一律不开放（MFA 补偿控制，设计第 14 节），其余按套餐与功能覆盖判定。
func (uc *AppUsecase) requireOpenAPI(ctx context.Context, tid uuid.UUID) error {
	if tid == PlatformTenantID {
		return ErrFeatureNotEnabled.WithMetadata("feature", FeatureOpenAPI)
	}
	return uc.d.Features.Require(ctx, tid, FeatureOpenAPI)
}

// begin 构造调用方并要求其租户开通 open_api（每个用例的开头）。
func (uc *AppUsecase) begin(ctx context.Context) (*Caller, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.requireOpenAPI(ctx, c.TenantID()); err != nil {
		return nil, err
	}
	return c, nil
}

// appResourceName 返回应用的资源名 apps/<ID>。
func appResourceName(id uuid.UUID) string { return "apps/" + id.String() }

// appAudit 构造一条应用审计；before / after 为 nil 表示无前值 / 后值（不赋类型化的 nil）。
func appAudit(tid, id uuid.UUID, action string, before, after *AppView, changed []string) AuditEntry {
	e := AuditEntry{
		TenantID: tid, Entity: auditEntityApp, Action: action, ResourceType: AppResourceType,
		ResourceName: appResourceName(id), ChangedFields: changed,
	}
	if before != nil {
		e.Old = before
	}
	if after != nil {
		e.New = after
	}
	return e
}

// publishApp 发布 app.changed（aggregate_version 为 0，apigw 据此使 AK 缓存失效）。
func (uc *AppUsecase) publishApp(ctx context.Context, tid, appID uuid.UUID, change AppChange, akIDs []string) error {
	return uc.d.Events.Publish(ctx, Event{
		TenantID: tid, AggregateID: appID.String(),
		Payload: AppChanged{AppID: appID, AccessKeyIDs: akIDs, Change: change},
	})
}

// publishAppKeys 以应用当前的全部 AK（含已过期）发布 app.changed（UpdateApp、DisableApp、EnableApp）。
func (uc *AppUsecase) publishAppKeys(ctx context.Context, tid, appID uuid.UUID, change AppChange) error {
	aks, err := uc.d.Keys.AccessKeyIDsOfApp(ctx, tid, appID)
	if err != nil {
		return err
	}
	return uc.publishApp(ctx, tid, appID, change, aks)
}

// manage 读取应用全貌并判定目标可管理性（mode 为 ManageFull 时读取自定义部门）。
func (uc *AppUsecase) manage(ctx context.Context, c *Caller, a *App, mode ManageMode) (*appState, error) {
	st, err := uc.states.load(ctx, a, nil, mode == ManageFull)
	if err != nil {
		return nil, err
	}
	t, err := st.target()
	if err != nil {
		return nil, err
	}
	if err := uc.d.Grants.CheckManageApp(ctx, c, t, mode); err != nil {
		return nil, err
	}
	return st, nil
}

// lockManagedApp 对应用行 FOR UPDATE 读取，再读取全貌并按 mode 判定目标可管理性（写操作）。
func (uc *AppUsecase) lockManagedApp(ctx context.Context, c *Caller, id uuid.UUID, mode ManageMode,
) (*appState, error) {
	a, err := uc.d.Apps.GetApp(ctx, c.TenantID(), id, LockUpdate)
	if err != nil {
		return nil, err
	}
	return uc.manage(ctx, c, a, mode)
}

// loadVisibleApp 不加锁读取应用全貌并判定可见性（读操作）。
func (uc *AppUsecase) loadVisibleApp(ctx context.Context, c *Caller, id uuid.UUID) (*appState, error) {
	a, err := uc.d.Apps.GetApp(ctx, c.TenantID(), id, LockNone)
	if err != nil {
		return nil, err
	}
	return uc.manage(ctx, c, a, ManageScopeOnly)
}

// Get 读取单个应用（GetApp）：不可见返回 APP_NOT_FOUND。应用与角色读自同一快照。
func (uc *AppUsecase) Get(ctx context.Context, id uuid.UUID) (*AppView, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	var out *AppView
	err = uc.d.Tx.InSnapshot(ctx, c.TenantID(), func(ctx context.Context) error {
		st, err := uc.loadVisibleApp(ctx, c, id)
		if err != nil {
			return err
		}
		out = st.view()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// List 按调用方的数据范围分页列出应用（ListApps）；q.Page 由 service 解析（多取 1 条判断下一页）。
// 本页、总数与角色读自同一快照。
func (uc *AppUsecase) List(ctx context.Context, q listing.Query) (*AppList, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	out := &AppList{}
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		scope := c.OrgScope()
		apps, err := uc.d.Apps.ListApps(ctx, tid, q, scope)
		if err != nil {
			return err
		}
		if out.Total, err = uc.d.Apps.CountApps(ctx, tid, q.Filter, scope); err != nil {
			return err
		}
		out.Apps, err = uc.withRoles(ctx, tid, apps)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// withRoles 批量补全应用的角色 ID（一条查询）。
func (uc *AppUsecase) withRoles(ctx context.Context, tid uuid.UUID, apps []*App) ([]*AppView, error) {
	out := make([]*AppView, 0, len(apps))
	if len(apps) == 0 {
		return out, nil
	}
	ids := make([]uuid.UUID, len(apps))
	for i, a := range apps {
		ids[i] = a.ID
	}
	bindings, err := uc.d.Roles.SubjectRoleIDs(ctx, tid, SubjectApp, ids)
	if err != nil {
		return nil, err
	}
	for _, a := range apps {
		out = append(out, &AppView{App: a, RoleIDs: sortedUnique(bindings[a.ID])})
	}
	return out, nil
}

// appCreateSpec 是校验与规范化后的创建输入。
type appCreateSpec struct {
	in        AppCreate
	scopes    []string
	allowlist []netip.Prefix
}

// validateCreate 校验并规范化 CreateApp 的输入（纯校验，不访问仓储）：显示名非空白、至少 1 个角色、scopes 与白名单
// 合法、限流取值；负责人为空时默认调用方本人，代租户（principal.HomeTenantID 非空）必须指定。
func validateCreate(ctx context.Context, c *Caller, in AppCreate) (appCreateSpec, error) {
	if err := validateAppDisplayName(in.DisplayName); err != nil {
		return appCreateSpec{}, err
	}
	if len(in.RoleIDs) == 0 {
		return appCreateSpec{}, InvalidField("app.roles", "至少 1 个")
	}
	scopes, err := normalizeAppScopes(in.Scopes)
	if err != nil {
		return appCreateSpec{}, err
	}
	allowlist, err := ParseAppAllowlist(in.IPAllowlist)
	if err != nil {
		return appCreateSpec{}, err
	}
	if err := validateAppRateLimit(in.RateLimit); err != nil {
		return appCreateSpec{}, err
	}
	if in.OwnerID == uuid.Nil {
		if p, ok := principal.From(ctx); ok && p.HomeTenantID != "" {
			return appCreateSpec{}, InvalidField("app.owner", "代租户创建应用时必须指定负责人")
		}
		in.OwnerID = c.ID()
	}
	in.RoleIDs = sortedUnique(in.RoleIDs)
	return appCreateSpec{in: in, scopes: nilIfEmpty(scopes), allowlist: nilIfEmpty(allowlist)}, nil
}

// nilIfEmpty 把空切片规范为 nil（与仓储读出的表示一致）。
func nilIfEmpty[T any](s []T) []T {
	if len(s) == 0 {
		return nil
	}
	return s
}

// Create 创建应用（CreateApp）：不含访问密钥、不发布事件；审计 app.created。
func (uc *AppUsecase) Create(ctx context.Context, in AppCreate) (*AppView, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	spec, err := validateCreate(ctx, c, in)
	if err != nil {
		return nil, err
	}
	tid, now, actor := c.TenantID(), uc.d.Clock.Now(), CreatedBy(ctx)
	a := &App{
		ID: uc.d.IDs.New(), TenantID: tid, DisplayName: spec.in.DisplayName, Description: spec.in.Description,
		State: AppStateActive, Scopes: spec.scopes, IPAllowlist: spec.allowlist, RateLimit: spec.in.RateLimit,
		OwnerUserID: spec.in.OwnerID, Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: actor, UpdatedBy: actor,
	}
	var out *AppView
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		out, err = uc.insertApp(ctx, c, a, spec.in.RoleIDs)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// insertApp 在事务内写入新应用。锁顺序：tenant_setting（应用数上限、与负责人状态变更串行）→ 角色 FOR KEY SHARE →
// 负责人 FOR SHARE；之后判定可授予性（角色按负责人部门、scopes），写入应用与角色绑定并审计。新应用的有效权限 ⊆ 角色
// 权限、数据范围由各角色在负责人部门上的范围合成，已被 CheckAssignRoles 逐个覆盖，不另做目标可管理性判定。
func (uc *AppUsecase) insertApp(ctx context.Context, c *Caller, a *App, roleIDs []uuid.UUID) (*AppView, error) {
	tid := a.TenantID
	if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
		return nil, err
	}
	n, err := uc.d.Apps.CountApps(ctx, tid, nil, OrgScope{All: true})
	if err != nil {
		return nil, err
	}
	if n >= MaxAppsPerTenant {
		return nil, ErrPreconditionFailed.WithMetadata("limit", strconv.Itoa(MaxAppsPerTenant))
	}
	roles, err := uc.lockAppRoles(ctx, tid, roleIDs)
	if err != nil {
		return nil, err
	}
	owner, rejected, err := uc.lockOwner(ctx, c, a.OwnerUserID)
	if err != nil {
		return nil, err
	}
	if rejected != nil {
		return nil, rejected
	}
	if err := uc.d.Grants.CheckAssignRoles(ctx, c, roles, owner.DepartmentID); err != nil {
		return nil, err
	}
	if len(a.Scopes) > 0 {
		if err := uc.d.Grants.CheckPermissions(c, a.Scopes); err != nil {
			return nil, err
		}
	}
	if err := uc.d.Apps.InsertApp(ctx, a); err != nil {
		return nil, err
	}
	bindings := map[uuid.UUID][]uuid.UUID{a.ID: roleIDs}
	if err := uc.d.Roles.InsertSubjectBindings(ctx, tid, SubjectApp, bindings); err != nil {
		return nil, err
	}
	view := &AppView{App: a, RoleIDs: roleIDs}
	if err := uc.d.Auditor.Record(ctx, appAudit(tid, a.ID, "created", nil, view, nil)); err != nil {
		return nil, err
	}
	return view, nil
}

// lockAppRoles 对引用的角色 LockKeyShare 读取（ids 须升序去重）；任何一个不存在返回 ErrRoleNotFound（metadata role 为
// 角色 ID）。与 UserUsecase.lockRoles 相同，为不修改 T2 的文件而在此复制。
func (uc *AppUsecase) lockAppRoles(ctx context.Context, tid uuid.UUID, ids []uuid.UUID) ([]*Role, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	roles, err := uc.d.Roles.GetRoles(ctx, tid, ids, LockKeyShare)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if !containsRole(roles, id) {
			return nil, ErrRoleNotFound.WithMetadata("role", id.String())
		}
	}
	return roles, nil
}

// containsRole 判断 roles 中是否有 ID 为 id 的角色。
func containsRole(roles []*Role, id uuid.UUID) bool {
	for _, r := range roles {
		if r.ID == id {
			return true
		}
	}
	return false
}

// lockOwner 对负责人 FOR SHARE 读取并判定（存在 → 不是调用方本人时须可见 → active）。三种业务结论（不存在、不可见
// 返回 USER_NOT_FOUND，不是 active 返回 INVALID_ARGUMENT field.app.owner）经 rejected 返回，由调用方决定何时报告；
// 其他错误（数据库、部门展开）经 err 立即返回——它们可能已使事务中止，不能暂存。
func (uc *AppUsecase) lockOwner(ctx context.Context, c *Caller, id uuid.UUID) (owner *User, rejected, err error) {
	u, err := uc.d.Users.GetUser(ctx, c.TenantID(), id, LockShare)
	if errors.Is(err, ErrUserNotFound) {
		return nil, err, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if !c.IsUser(u.ID) {
		ok, err := c.SeesUser(ctx, u)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return nil, ErrUserNotFound.WithMetadata("user_id", u.ID.String()), nil
		}
	}
	if !u.Active() {
		return nil, InvalidField("app.owner", "负责人须为有效用户"), nil
	}
	return u, nil, nil
}

// Disable 禁用应用（DisableApp）：只要求应用可见（只降低能力），已禁用时幂等返回。
func (uc *AppUsecase) Disable(ctx context.Context, id uuid.UUID, expected int64) (*AppView, error) {
	return uc.setState(ctx, id, expected, AppStateDisabled)
}

// Enable 启用应用（EnableApp）：先取租户级锁（与负责人禁用 / 删除串行），要求目标可全量管理、负责人有效；
// 已启用时幂等返回。
func (uc *AppUsecase) Enable(ctx context.Context, id uuid.UUID, expected int64) (*AppView, error) {
	return uc.setState(ctx, id, expected, AppStateActive)
}

// setState 是 Disable / Enable 的实现。
func (uc *AppUsecase) setState(ctx context.Context, id uuid.UUID, expected int64, state AppState) (*AppView, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	var out *AppView
	err = uc.d.Tx.InTx(ctx, c.TenantID(), func(ctx context.Context) error {
		var err error
		out, err = uc.changeState(ctx, c, id, expected, state)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// changeState 在事务内修改应用状态：可管理性 → etag → 幂等 → （启用时）负责人有效 → 写入、发布 app.changed 并审计。
func (uc *AppUsecase) changeState(ctx context.Context, c *Caller, id uuid.UUID, expected int64, state AppState,
) (*AppView, error) {
	tid := c.TenantID()
	mode, action, change := ManageScopeOnly, "disabled", AppDisabled
	if state == AppStateActive {
		mode, action, change = ManageFull, "enabled", AppEnabled
	}
	if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
		return nil, err
	}
	st, err := uc.lockManagedApp(ctx, c, id, mode)
	if err != nil {
		return nil, err
	}
	if err := checkRevision(expected, st.app.Revision); err != nil {
		return nil, err
	}
	if st.app.State == state {
		return st.view(), nil
	}
	if state == AppStateActive && (st.owner == nil || !st.owner.Active()) {
		return nil, ErrPreconditionFailed.WithMetadata("owner", "users/"+st.app.OwnerUserID.String())
	}
	updated, err := uc.d.Apps.SetAppState(ctx, tid, id, state)
	if err != nil {
		return nil, err
	}
	if state == AppStateDisabled {
		if err := uc.d.Versions.invalidate(ctx, uc.d.Auditor, tid, EpochApp, id, "app_disabled"); err != nil {
			return nil, err
		}
	}
	if err := uc.publishAppKeys(ctx, tid, id, change); err != nil {
		return nil, err
	}
	after := &AppView{App: updated, RoleIDs: st.roleIDs()}
	if err := uc.d.Auditor.Record(ctx, appAudit(tid, id, action, st.view(), after, []string{"state"})); err != nil {
		return nil, err
	}
	return after, nil
}

// Delete 删除应用（DeleteApp）：要求目标可全量管理；force 为 false 且仍有有效密钥时返回 PRECONDITION_FAILED
// （metadata access_keys）。删除全部密钥（含已过期）、角色绑定与应用行，发布 app.changed（列出被删除的 AK），
// 审计应用与每个被删除的密钥各一条（ADR-0028）。
func (uc *AppUsecase) Delete(ctx context.Context, id uuid.UUID, expected int64, force bool) error {
	c, err := uc.begin(ctx)
	if err != nil {
		return err
	}
	return uc.d.Tx.InTx(ctx, c.TenantID(), func(ctx context.Context) error {
		if _, err := uc.d.Versions.LockTenant(ctx, c.TenantID()); err != nil {
			return err
		}
		st, err := uc.lockManagedApp(ctx, c, id, ManageFull)
		if err != nil {
			return err
		}
		if err := checkRevision(expected, st.app.Revision); err != nil {
			return err
		}
		if !force {
			n, err := uc.d.Keys.CountValidAccessKeys(ctx, c.TenantID(), id, uc.d.Clock.Now())
			if err != nil {
				return err
			}
			if n > 0 {
				return ErrPreconditionFailed.WithMetadata("access_keys", strconv.Itoa(n))
			}
		}
		return uc.cascadeDelete(ctx, st)
	})
}

// cascadeDelete 删除已锁定并通过校验的应用：密钥 → 角色绑定 → 应用行，发布 app.changed 并逐个资源审计。
func (uc *AppUsecase) cascadeDelete(ctx context.Context, st *appState) error {
	tid, id := st.app.TenantID, st.app.ID
	keys, err := uc.d.Keys.DeleteAppAccessKeys(ctx, tid, id)
	if err != nil {
		return err
	}
	if _, err := uc.d.Roles.DeleteSubjectBindings(ctx, tid, SubjectApp, id); err != nil {
		return err
	}
	if err := uc.d.Versions.invalidate(ctx, uc.d.Auditor, tid, EpochApp, id, "app_deleted"); err != nil {
		return err
	}
	if err := uc.d.Apps.DeleteApp(ctx, tid, id); err != nil {
		return err
	}
	aks := make([]string, len(keys))
	audits := make([]AuditEntry, 0, 1+len(keys))
	audits = append(audits, appAudit(tid, id, "deleted", st.view(), nil, nil))
	for i, k := range keys {
		aks[i] = k.AccessKeyID
		audits = append(audits, accessKeyAudit(tid, k, "deleted", uc.keyView(k, ""), nil, nil))
	}
	if err := uc.publishApp(ctx, tid, id, AppDeleted, aks); err != nil {
		return err
	}
	return uc.d.Auditor.Record(ctx, audits...)
}
