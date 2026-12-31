package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义租户与安全策略的写仓储端口（设计文档第 5.3、6.6、7.1、9.1 节，T3）。tenant 为平台级表（无 RLS）；
// tenant_setting 为租户表，按租户事务的 app.tenant_id 受 RLS 约束。

// TenantPatch 是 UpdateTenant 可修改的字段，nil 表示不修改。两类覆盖值各自整体替换。
type TenantPatch struct {
	DisplayName      *string
	PlanCode         *string
	FeatureOverrides *map[string]bool
	QuotaOverrides   *map[string]int64
	StorageTier      *StorageTier
}

// TenantStateRow 是 ListTenantStates 的一项。
type TenantStateRow struct {
	ID          uuid.UUID
	State       TenantState
	StorageTier StorageTier
	// Revision 为 tenant.revision（租户事件的 aggregate_version 同源）。
	Revision    int64
	TenantEpoch int64
}

// TenantRepo 是 tenant 表与新租户 tenant_setting 的写仓储（T3，data 实现）。
//
// 锁语义（P4 IAM 设计第 7 节）：
// UpdateTenant、DisableTenant、EnableTenant 的事务通过 LockTenantRow 依次锁 tenant_setting 和 tenant 行；
// 创建租户的事务只插入新行，并发同编码时后到者在唯一索引上等待先到者提交。
type TenantRepo interface {
	// InsertTenant 写入租户行（字段由调用方填好：ID、Revision = 1、时间；created_by / updated_by 取 context 主体）。
	// 必须在新租户的事务内调用。编码或 ID 已被占用、平台租户已存在（uk_tenant_code、pk_tenant、uk_tenant_is_platform）
	// 返回 ErrTenantCodeDuplicated（metadata code）。
	InsertTenant(ctx context.Context, t *Tenant) error
	// InsertTenantSetting 写入新租户的设置行：完整安全策略 policy、catalog_version = 0（随后由目录模板写入设置），
	// 版本与 revision 取列默认值（1）。必须在该租户的事务内调用（RLS WITH CHECK）。
	InsertTenantSetting(ctx context.Context, tenantID, settingID uuid.UUID, policy *SecurityPolicy) error
	// LockTenantRow 对同租户的 tenant_setting、tenant 行依次 FOR UPDATE，返回租户。
	// 必须在事务内调用；不存在返回 ErrTenantNotFound（metadata tenant_id）。
	LockTenantRow(ctx context.Context, id uuid.UUID) (*Tenant, error)
	// UpdateTenant 按 patch 更新并 revision + 1，返回更新后的租户；调用方须已 LockTenantRow 并完成校验。
	// 不存在返回 ErrTenantNotFound（metadata tenant_id）。
	UpdateTenant(ctx context.Context, id uuid.UUID, patch TenantPatch) (*Tenant, error)
	// MarkTenantDisabled 停用租户：state = disabled、disabled_at = sessions_not_before = at，tenant_epoch、revision 各加一，
	// 返回更新后的租户；调用方须已 LockTenantRow。不存在返回 ErrTenantNotFound（metadata tenant_id）。
	MarkTenantDisabled(ctx context.Context, id uuid.UUID, at time.Time) (*Tenant, error)
	// MarkTenantEnabled 启用租户：state = active、disabled_at 清空，保留 sessions_not_before（停用前的会话重新启用后
	// 仍不能刷新），revision + 1，返回更新后的租户；调用方须已 LockTenantRow。不存在返回 ErrTenantNotFound（metadata tenant_id）。
	MarkTenantEnabled(ctx context.Context, id uuid.UUID) (*Tenant, error)
	// ListTenants 按条件分页列出租户（必须在事务内调用，与 CountTenants 读自同一快照）。过滤字段：state
	// （STATE_ACTIVE / STATE_DISABLED）、plan（套餐编码）、code（支持前缀）、display_name（前缀）；
	// 排序字段：create_time（默认降序）、code。
	ListTenants(ctx context.Context, q listing.Query) ([]*Tenant, error)
	// CountTenants 返回与 ListTenants 相同过滤条件（不含分页）的总数。
	CountTenants(ctx context.Context, filter []listing.FilterCondition) (int64, error)
	// ListTenantStates 按 ID 升序返回 ID 大于 after 的至多 limit 个租户的状态、档位与 revision（可在事务外调用）。
	ListTenantStates(ctx context.Context, after uuid.UUID, limit int) ([]TenantStateRow, error)
	// BatchQuotaInputs 直接读取主库中指定租户的套餐、覆盖值与修订，忽略不存在的 ID。
	BatchQuotaInputs(ctx context.Context, ids []uuid.UUID) ([]TenantQuotaInput, error)
}

// SecurityPolicyRepo 是安全策略的写仓储（T3），必须在该租户的事务内、Versions.LockTenant 之后调用；
// 加锁与读取复用 T1 的 Versions.LockTenant 与 PolicyReader.GetSecurityPolicy。
type SecurityPolicyRepo interface {
	// UpdateSecurityPolicy 写入完整策略 p 并 revision + 1，返回新的 revision 与 updated_at；
	// 设置行不存在（含 RLS 不可见）返回 ErrTenantNotFound（metadata tenant_id）。
	UpdateSecurityPolicy(ctx context.Context, tenantID uuid.UUID, p *SecurityPolicy) (revision int64,
		updatedAt time.Time, err error)
}
