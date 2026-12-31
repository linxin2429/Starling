package biz

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现租户用例（TenantService，设计文档第 5.3、6.6、7.1、8.3、9.1 节，T3）。TenantService 是平台级接口：
// 调用方必须是平台租户的用户主体（代租户主体必须是平台超级管理员），由 requirePlatformUser 统一判定。
// 写路径通过 LockTenantRow 依次锁 tenant_setting 和 tenant 行；
// 建租户只插入新行（编排见 tenant_provision.go）。

const (
	// TenantResourceType 是租户的资源类型。
	TenantResourceType = "iam.iot/Tenant"
	// auditEntityTenant 是租户审计的实体（subject audit.iam.tenant.<action>）。
	auditEntityTenant = "tenant"
	// maxTenantNameLen 是租户显示名的最大字符数（与 proto、tenant 的 CHECK 约束一致）。
	maxTenantNameLen = 64
)

// tenantCodePattern 是租户编码格式（与 proto 校验、tenant 的 CHECK 约束一致）。
var tenantCodePattern = regexp.MustCompile(`^[a-z][a-z0-9-]{1,31}$`)

// TenantView 是用例返回的租户：租户行与生效功能（也作为租户审计的前后值，service 注册编码）。
type TenantView struct {
	Tenant *Tenant
	// Features 为生效的功能编码（升序）。
	Features []string
	// Quotas 为本次修订的全部有效配额。
	Quotas map[string]int64
}

// TenantList 是 ListTenants 的结果。
type TenantList struct {
	// Tenants 为本次读取的租户（可能比页大小多 1 条，由 service 截断）。
	Tenants []*TenantView
	// Total 为满足过滤条件的总数。
	Total int64
}

// TenantAdmin 是建租户时一并创建的用户（初始管理员、演示用户）的输入。
type TenantAdmin struct {
	// Username 为登录名（统一转为小写）。
	Username string
	// DisplayName 为显示名，可为空。
	DisplayName string
	// Password 为初始口令（明文，只在事务外哈希）。
	Password string
	// Email 为邮箱，可为空（为空时不调用 KMS）。
	Email string
}

// TenantCreate 是 CreateTenant 的输入。
type TenantCreate struct {
	Code        string
	DisplayName string
	// PlanCode 为套餐编码（service 已去掉 plans/ 前缀）。
	PlanCode string
	// StorageTier 为未指定时取套餐默认档位。
	StorageTier StorageTier
	// FeatureOverrides 为功能开关覆盖；nil 表示无覆盖。
	FeatureOverrides map[string]bool
	QuotaOverrides   map[string]int64
	// Admin 为初始管理员（必填）。
	Admin *TenantAdmin
}

// TenantUpdate 是 UpdateTenant 的输入：字段为 nil 表示不修改（update_mask 不含该字段）。
type TenantUpdate struct {
	ID          uuid.UUID
	DisplayName *string
	PlanCode    *string
	// FeatureOverrides 非 nil 时整体替换。
	FeatureOverrides *map[string]bool
	QuotaOverrides   *map[string]int64
	StorageTier      *StorageTier
	// ExpectedRevision 为期望的 revision（etag）；0 表示不校验。
	ExpectedRevision int64
}

// TenantDeps 是租户用例的依赖。
type TenantDeps struct {
	Versions  *Versions
	Tx        Transactor
	Tenants   TenantReader
	Repo      TenantRepo
	Catalog   *Catalog
	Features  *FeatureGate
	Templates *CatalogSyncer
	Roles     RoleRepo
	Users     UserRepo
	Apps      AppRepo
	Passwords *Passwords
	Sealer    PIISealer
	Bounds    PolicyBounds
	Events    EventPublisher
	Auditor   Auditor
	Clock     Clock
	IDs       IDGenerator
}

// TenantUsecase 实现 TenantService 的全部用例、ListTenantStates 与建租户编排（CreateTenant、bootstrap、seed 共用）。
// 可并发使用。
type TenantUsecase struct {
	d TenantDeps
}

// NewTenantUsecase 创建租户用例。
func NewTenantUsecase(d TenantDeps) *TenantUsecase {
	return &TenantUsecase{d: d}
}

// requirePlatformUser 判定调用方可以调用平台级接口（设计第 8.3 节，全模块唯一的实现）：context 主体必须是用户、
// 操作者所属租户为平台租户；代租户主体（带 htid）还必须是平台超级管理员（设计第 9.3 节只允许 padm 代租户，
// iam 不单独依赖 apigw 保证这一点）。否则返回 PERMISSION_DENIED。
func requirePlatformUser(ctx context.Context) error {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.ActorTenantID() != PlatformTenantID.String() ||
		p.HomeTenantID != "" && !p.PlatformAdmin {
		return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "只有平台租户的用户可以调用平台级接口")
	}
	return nil
}

// Authorize 判定调用方可以调用 TenantService（同 requirePlatformUser）。service 在解析资源名、过滤条件、分页令牌与
// 掩码之前先调用，使不满足条件的调用方无论输入如何都得到 PERMISSION_DENIED；各用例方法仍各自判定。
func (uc *TenantUsecase) Authorize(ctx context.Context) error {
	return requirePlatformUser(ctx)
}

func (uc *TenantUsecase) view(t *Tenant) (*TenantView, error) {
	limits, err := uc.effectiveQuotas(t.PlanCode, t.QuotaOverrides)
	if err != nil {
		return nil, err
	}
	return &TenantView{Tenant: t, Features: uc.d.Features.TenantFeatures(t), Quotas: limits}, nil
}

func (uc *TenantUsecase) changeViews(cur, updated *Tenant) (*TenantView, *TenantView, error) {
	before, err := uc.view(cur)
	if err != nil {
		return nil, nil, err
	}
	after, err := uc.view(updated)
	if err != nil {
		return nil, nil, err
	}
	return before, after, nil
}

// checkPlan 校验可分配给普通租户的套餐：不存在返回 PLAN_NOT_FOUND（metadata plan），内部套餐返回字段错误。
func (uc *TenantUsecase) checkPlan(field, code string) (Plan, error) {
	plan, ok := uc.d.Catalog.Plan(code)
	if !ok {
		return Plan{}, ErrPlanNotFound.WithMetadata("plan", code)
	}
	if plan.Internal {
		return Plan{}, InvalidField(field, "内部套餐不能分配给普通租户")
	}
	return plan, nil
}

// checkFeatures 校验新提交的功能覆盖只包含当前目录中的功能编码。
func (uc *TenantUsecase) checkFeatures(field string, m map[string]bool) error {
	for _, code := range slices.Sorted(maps.Keys(m)) {
		if _, ok := uc.d.Catalog.Feature(code); !ok {
			return InvalidField(field, "未知的功能编码 "+code)
		}
	}
	return nil
}

// checkTenantName 校验显示名：去首尾空白后非空、不超过 64 个字符。
func checkTenantName(field, name string) error {
	switch {
	case strings.TrimSpace(name) == "":
		return InvalidField(field, "必填")
	case utf8.RuneCountInString(name) > maxTenantNameLen:
		return InvalidField(field, fmt.Sprintf("最多 %d 个字符", maxTenantNameLen))
	}
	return nil
}

// tenantAudit 构造一条租户审计；before / after 为 nil 表示无前值 / 后值。
func tenantAudit(id uuid.UUID, action string, before, after *TenantView, changed []string) AuditEntry {
	e := AuditEntry{
		TenantID: id, Entity: auditEntityTenant, Action: action, ResourceType: TenantResourceType,
		ResourceName: "tenants/" + id.String(), ChangedFields: changed,
	}
	if before != nil && after != nil {
		before, after = quotaAuditView(before, after), quotaAuditView(after, before)
	}
	if before != nil {
		e.Old = before
	}
	if after != nil {
		e.New = after
	}
	return e
}

// tenantEvent 构造租户事件：aggregate_version 为变更后的 tenant.revision。
func tenantEvent(t *Tenant, payload EventPayload) Event {
	return Event{TenantID: t.ID, AggregateID: t.ID.String(), AggregateVersion: t.Revision, Payload: payload}
}

// Get 读取单个租户（GetTenant，事务外读平台级表）。
func (uc *TenantUsecase) Get(ctx context.Context, id uuid.UUID) (*TenantView, error) {
	if err := requirePlatformUser(ctx); err != nil {
		return nil, err
	}
	t, err := uc.d.Tenants.GetTenant(ctx, id)
	if err != nil {
		return nil, err
	}
	return uc.view(t)
}

// List 分页列出租户（ListTenants）：本页与总数读自同一快照；q.Page 由 service 解析（多取 1 条判断下一页）。
func (uc *TenantUsecase) List(ctx context.Context, q listing.Query) (*TenantList, error) {
	if err := requirePlatformUser(ctx); err != nil {
		return nil, err
	}
	var (
		rows  []*Tenant
		total int64
	)
	err := uc.d.Tx.InSnapshot(ctx, PlatformTenantID, func(ctx context.Context) error {
		var err error
		if rows, err = uc.d.Repo.ListTenants(ctx, q); err != nil {
			return err
		}
		total, err = uc.d.Repo.CountTenants(ctx, q.Filter)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := &TenantList{Tenants: make([]*TenantView, len(rows)), Total: total}
	for i, t := range rows {
		if out.Tenants[i], err = uc.view(t); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Create 创建租户（CreateTenant）：先完成全部与库内状态无关的字段校验，再预查编码，在事务外准备初始管理员的
// 口令哈希与 PII 密文，最后经 provision 在新租户的单个事务内写入租户、默认安全策略、内置角色、管理员与角色绑定，
// 发布事件并审计。
func (uc *TenantUsecase) Create(ctx context.Context, in TenantCreate) (*TenantView, error) {
	if err := requirePlatformUser(ctx); err != nil {
		return nil, err
	}
	t, err := uc.newTenant(in)
	if err != nil {
		return nil, err
	}
	if in.Admin == nil {
		return nil, InvalidField("tenant.initial_admin", "必填")
	}
	adminIn, err := normalizeProvisionUser(*in.Admin, "tenant.initial_admin")
	if err != nil {
		return nil, err
	}
	switch _, err := uc.d.Tenants.GetTenantByCode(ctx, t.Code); {
	case err == nil:
		return nil, ErrTenantCodeDuplicated.WithMetadata("code", t.Code)
	case !errors.Is(err, ErrTenantNotFound):
		return nil, err
	}
	policy := uc.d.Bounds.Defaults
	admin, err := uc.prepareUser(ctx, t.ID, adminIn, uc.d.Bounds.Effective(&policy, false).Password, true)
	if err != nil {
		return nil, err
	}
	return uc.provision(ctx, tenantProvision{
		tenant: t, policy: policy, users: []provisionUser{{user: admin, template: TemplateTenantAdmin}},
	})
}

// newTenant 校验 CreateTenant 的租户字段并构造新租户行（ID 预先生成）。
func (uc *TenantUsecase) newTenant(in TenantCreate) (*Tenant, error) {
	switch {
	case in.Code == "":
		return nil, InvalidField("tenant.code", "必填")
	case !tenantCodePattern.MatchString(in.Code):
		return nil, InvalidField("tenant.code", "格式非法")
	case in.Code == PlatformTenantCode:
		return nil, ErrTenantCodeDuplicated.WithMetadata("code", in.Code)
	}
	if err := checkTenantName("tenant.display_name", in.DisplayName); err != nil {
		return nil, err
	}
	if in.PlanCode == "" {
		return nil, InvalidField("tenant.plan", "必填")
	}
	plan, err := uc.checkPlan("tenant.plan", in.PlanCode)
	if err != nil {
		return nil, err
	}
	tier := in.StorageTier
	switch {
	case tier == StorageTierUnspecified:
		tier = plan.DefaultStorageTier
	case !tier.Valid():
		return nil, InvalidField("tenant.storage_tier", "取值非法")
	}
	if err := uc.checkFeatures("tenant.feature_overrides", in.FeatureOverrides); err != nil {
		return nil, err
	}
	overrides, err := normalizeQuotas(plan, in.QuotaOverrides)
	if err != nil {
		return nil, err
	}
	now := uc.d.Clock.Now()
	return &Tenant{
		ID: uc.d.IDs.New(), Code: in.Code, DisplayName: in.DisplayName, State: TenantActive, PlanCode: plan.Code,
		StorageTier: tier, FeatureOverrides: maps.Clone(in.FeatureOverrides), QuotaOverrides: overrides,
		Revision: 1, CreatedAt: now, UpdatedAt: now,
	}, nil
}

// Update 按掩码更新租户。平台租户只允许改显示名，未变更时幂等返回。
func (uc *TenantUsecase) Update(ctx context.Context, in TenantUpdate) (*TenantView, error) {
	if err := requirePlatformUser(ctx); err != nil {
		return nil, err
	}
	if in.DisplayName != nil {
		if err := checkTenantName("tenant.display_name", *in.DisplayName); err != nil {
			return nil, err
		}
	}
	if in.PlanCode != nil && *in.PlanCode == "" {
		return nil, InvalidField("tenant.plan", "必填")
	}
	if in.StorageTier != nil && !in.StorageTier.Valid() {
		return nil, InvalidField("tenant.storage_tier", "取值非法")
	}
	var out *TenantView
	err := uc.d.Tx.InTx(ctx, in.ID, func(ctx context.Context) error {
		var err error
		out, err = uc.updateLocked(ctx, in)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// updateLocked 是 Update 在事务内的部分：锁 tenant 行、校验 etag 与实际变化，写入、发布事件并审计。
func (uc *TenantUsecase) updateLocked(ctx context.Context, in TenantUpdate) (*TenantView, error) {
	cur, err := uc.d.Repo.LockTenantRow(ctx, in.ID)
	if err != nil {
		return nil, err
	}
	if err := checkRevision(in.ExpectedRevision, cur.Revision); err != nil {
		return nil, err
	}
	if in.QuotaOverrides != nil {
		code := cur.PlanCode
		if in.PlanCode != nil {
			code = *in.PlanCode
		}
		if cur.IsPlatform && !maps.Equal(cur.QuotaOverrides, *in.QuotaOverrides) {
			return nil, ErrPlatformTenantProtected
		}
		plan, ok := uc.d.Catalog.Plan(code)
		if !ok {
			return nil, ErrPlanNotFound.WithMetadata("plan", code)
		}
		overrides, err := normalizeQuotas(plan, *in.QuotaOverrides)
		if err != nil {
			return nil, err
		}
		in.QuotaOverrides = &overrides
	}
	return uc.applyTenantUpdate(ctx, cur, in)
}

// applyTenantUpdate 供 Update 和存量限额保留命令在同一租户锁内提交，后者只能补缺。
func (uc *TenantUsecase) applyTenantUpdate(ctx context.Context, cur *Tenant, in TenantUpdate) (*TenantView, error) {
	if cur.ID != in.ID {
		return nil, errorx.Internal(errorx.ReasonInternal, "更新目标与已锁定租户不一致")
	}
	patch, changed := tenantChanges(cur, in)
	if err := uc.checkPatch(cur, patch); err != nil {
		return nil, err
	}
	if len(changed) == 0 {
		return uc.view(cur)
	}
	updated, err := uc.d.Repo.UpdateTenant(ctx, in.ID, patch)
	if err != nil {
		return nil, err
	}
	before, after, err := uc.changeViews(cur, updated)
	if err != nil {
		return nil, err
	}
	if tenantGrantReduced(uc.d.Catalog, before, after) {
		if err := uc.d.Versions.invalidateShared(ctx, uc.d.Auditor, in.ID, "tenant_features_reduced"); err != nil {
			return nil, err
		}
		// 存储档位收缩时可能保留 open_api，不能依赖 app.changed 广播。
		if _, err := uc.d.Versions.BumpPerm(ctx, in.ID, PermReasonGrantEpochChanged, nil); err != nil {
			return nil, err
		}
	}
	if err := uc.d.Events.Publish(ctx, tenantUpdateEvents(before, after, changed)...); err != nil {
		return nil, err
	}
	return after, uc.d.Auditor.Record(ctx, tenantAudit(in.ID, "updated", before, after, changed))
}

// checkPatch 校验实际发生变化的字段。
func (uc *TenantUsecase) checkPatch(cur *Tenant, patch TenantPatch) error {
	if cur.IsPlatform && (patch.PlanCode != nil || patch.FeatureOverrides != nil ||
		patch.QuotaOverrides != nil || patch.StorageTier != nil) {
		return ErrPlatformTenantProtected
	}
	if patch.PlanCode != nil {
		if _, err := uc.checkPlan("tenant.plan", *patch.PlanCode); err != nil {
			return err
		}
	}
	if patch.FeatureOverrides != nil {
		return uc.checkFeatures("tenant.feature_overrides", *patch.FeatureOverrides)
	}
	return nil
}

// tenantUpdateEvents 返回租户更新的事件：tenant.updated，以及 open_api 因本次更新不再生效时的租户级 app.changed
// （app_id 为空，apigw 清除该租户全部 AK 缓存；aggregate_id 为租户 ID）。
func tenantUpdateEvents(before, after *TenantView, changed []string) []Event {
	t := after.Tenant
	events := []Event{tenantEvent(t, TenantUpdated{
		PlanCode: t.PlanCode, Features: after.Features, ChangedFields: changed,
	})}
	if slices.Contains(before.Features, FeatureOpenAPI) && !slices.Contains(after.Features, FeatureOpenAPI) {
		events = append(events, Event{
			TenantID: t.ID, AggregateID: t.ID.String(),
			Payload: AppChanged{AppID: uuid.Nil, Change: AppTenantAppsDisabled},
		})
	}
	return events
}

// tenantChanges 返回相对当前租户实际发生变化的字段（patch 只含变化的字段）与变化的字段名（升序）。
func tenantChanges(cur *Tenant, in TenantUpdate) (TenantPatch, []string) {
	var (
		patch   TenantPatch
		changed []string
	)
	if in.DisplayName != nil && *in.DisplayName != cur.DisplayName {
		patch.DisplayName = in.DisplayName
		changed = append(changed, "display_name")
	}
	if in.FeatureOverrides != nil && !maps.Equal(*in.FeatureOverrides, cur.FeatureOverrides) {
		patch.FeatureOverrides = in.FeatureOverrides
		changed = append(changed, "feature_overrides")
	}
	if in.PlanCode != nil && *in.PlanCode != cur.PlanCode {
		patch.PlanCode = in.PlanCode
		changed = append(changed, "plan")
	}
	if in.QuotaOverrides != nil && !maps.Equal(*in.QuotaOverrides, cur.QuotaOverrides) {
		patch.QuotaOverrides = in.QuotaOverrides
		changed = append(changed, "quota_overrides")
	}
	if in.StorageTier != nil && *in.StorageTier != cur.StorageTier {
		patch.StorageTier = in.StorageTier
		changed = append(changed, "storage_tier")
	}
	return patch, changed
}

// Disable 停用租户（DisableTenant）：平台租户受保护；已停用时幂等返回。停用设置 disabled_at 与 sessions_not_before
// 为当前时间、revision + 1，发布 tenant.disabled 并审计。会话由 T4 的清理任务分批落库，本用例不发令牌失效事件。
func (uc *TenantUsecase) Disable(ctx context.Context, id uuid.UUID, expected int64) (*TenantView, error) {
	return uc.setState(ctx, id, expected, true)
}

// Enable 启用租户（EnableTenant）：已启用时幂等返回（平台租户恒为 active）。启用清空 disabled_at、保留
// sessions_not_before，revision + 1，发布 tenant.enabled 并审计。
func (uc *TenantUsecase) Enable(ctx context.Context, id uuid.UUID, expected int64) (*TenantView, error) {
	return uc.setState(ctx, id, expected, false)
}

// setState 是 Disable / Enable 的实现（事务内依次锁 tenant_setting 和 tenant 行）。
func (uc *TenantUsecase) setState(ctx context.Context, id uuid.UUID, expected int64, disable bool,
) (*TenantView, error) {
	if err := requirePlatformUser(ctx); err != nil {
		return nil, err
	}
	var out *TenantView
	err := uc.d.Tx.InTx(ctx, id, func(ctx context.Context) error {
		cur, err := uc.d.Repo.LockTenantRow(ctx, id)
		if err != nil {
			return err
		}
		if err := checkRevision(expected, cur.Revision); err != nil {
			return err
		}
		if disable && cur.IsPlatform {
			return ErrPlatformTenantProtected
		}
		if cur.Active() != disable {
			out, err = uc.view(cur)
			return err
		}
		updated, change, err := uc.writeTenantState(ctx, cur, disable)
		if err != nil {
			return err
		}
		ev := tenantEvent(updated, change)
		if err := uc.d.Events.Publish(ctx, ev); err != nil {
			return err
		}
		_, action := ev.Payload.EventName()
		before, after, err := uc.changeViews(cur, updated)
		if err != nil {
			return err
		}
		out = after
		entries := []AuditEntry{tenantAudit(id, action, before, out, []string{"state"})}
		if disable {
			step := EpochStep{Kind: EpochTenant, ID: id, After: updated.TenantEpoch}
			entries = append(entries, epochAudit(id, step, "tenant_disabled"))
		}
		return uc.d.Auditor.Record(ctx, entries...)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// writeTenantState 写入状态并构造事件。数据库时间精度可能低于时钟，停用水位应取仓储返回值。
func (uc *TenantUsecase) writeTenantState(ctx context.Context, cur *Tenant, disable bool,
) (*Tenant, TenantStateChanged, error) {
	now := uc.d.Clock.Now()
	var (
		updated *Tenant
		err     error
	)
	if disable {
		updated, err = uc.d.Repo.MarkTenantDisabled(ctx, cur.ID, now)
	} else {
		updated, err = uc.d.Repo.MarkTenantEnabled(ctx, cur.ID)
	}
	if err != nil {
		return nil, TenantStateChanged{}, err
	}
	if updated == nil || updated.ID != cur.ID || cur.TenantEpoch <= 0 || updated.TenantEpoch <= 0 ||
		(disable && updated.TenantEpoch-1 != cur.TenantEpoch) || (!disable && updated.TenantEpoch != cur.TenantEpoch) {
		return nil, TenantStateChanged{}, errorx.Internal(errorx.ReasonInternal, "租户状态变更后授权代次不符")
	}
	if disable {
		if updated.SessionsNotBefore == nil {
			return nil, TenantStateChanged{}, errorx.Internal(errorx.ReasonInternal, "停用租户后缺少会话下限时间")
		}
		now = *updated.SessionsNotBefore
	}
	return updated, TenantStateChanged{Disabled: disable, ChangeTime: now, TenantEpoch: updated.TenantEpoch}, nil
}

// ListStates 按 ID 升序返回 ID 大于 after 的至多 limit 个租户的状态（ListTenantStates）。调用方为服务主体，
// 由 grpcx 的主体类型校验与 internal.callers 白名单把关，本方法不做调用方判定。
func (uc *TenantUsecase) ListStates(ctx context.Context, after uuid.UUID, limit int) ([]TenantStateRow, error) {
	return uc.d.Repo.ListTenantStates(ctx, after, limit)
}
