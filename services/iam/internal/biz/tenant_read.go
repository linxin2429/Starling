package biz

import (
	"context"
	"maps"
	"time"

	"github.com/google/uuid"
)

// StorageTier 是设备数据保留档位（数值与 iamv1.StorageTier 一致）。
type StorageTier int

// 存储档位。
const (
	StorageTierUnspecified StorageTier = iota
	StorageTierD30
	StorageTierD90
	StorageTierD365
	StorageTierD1095
)

var storageTierNames = map[StorageTier]string{
	StorageTierD30: "d30", StorageTierD90: "d90", StorageTierD365: "d365", StorageTierD1095: "d1095",
}

// String 返回存储值（tenant.storage_tier）；未指定时为空串。
func (t StorageTier) String() string { return storageTierNames[t] }

// Valid 判断是否为已定义的档位（不含未指定）。
func (t StorageTier) Valid() bool { _, ok := storageTierNames[t]; return ok }

// ParseStorageTier 解析存储值。
func ParseStorageTier(v string) (StorageTier, bool) {
	for k, name := range storageTierNames {
		if name == v {
			return k, true
		}
	}
	return StorageTierUnspecified, false
}

// TenantState 是租户状态。
type TenantState string

// 租户状态。
const (
	TenantActive   TenantState = "active"
	TenantDisabled TenantState = "disabled"
)

// Tenant 是租户（平台级 tenant 表）。
type Tenant struct {
	ID                uuid.UUID
	Code              string
	DisplayName       string
	State             TenantState
	PlanCode          string
	StorageTier       StorageTier
	FeatureOverrides  map[string]bool
	QuotaOverrides    map[string]int64
	IsPlatform        bool
	DisabledAt        *time.Time
	SessionsNotBefore *time.Time
	Revision          int64
	TenantEpoch       int64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// Clone 返回深拷贝。
func (t *Tenant) Clone() *Tenant {
	c := *t
	c.FeatureOverrides = maps.Clone(t.FeatureOverrides)
	c.QuotaOverrides = maps.Clone(t.QuotaOverrides)
	return &c
}

// Active 判断租户是否为正常状态。
func (t *Tenant) Active() bool { return t.State == TenantActive }

// TenantReader 是 tenant 表的只读仓储（T1 共享端口）：tenant 为平台级表，不受 RLS 约束，
// 可在任意租户事务内或事务外读取。
type TenantReader interface {
	// GetTenant 按 ID 读取；不存在时返回 ErrTenantNotFound。
	GetTenant(ctx context.Context, id uuid.UUID) (*Tenant, error)
	// GetTenantByCode 按编码读取；不存在时返回 ErrTenantNotFound。
	GetTenantByCode(ctx context.Context, code string) (*Tenant, error)
	// ListTenantIDs 按 ID 升序返回 ID 大于 after 的至多 limit 个租户（遍历全部租户的后台任务使用）。
	ListTenantIDs(ctx context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error)
}

// ForEachTenant 按 ID 顺序遍历全部租户，逐个调用 fn；fn 返回错误时停止并返回该错误。
func ForEachTenant(ctx context.Context, r TenantReader, batch int,
	fn func(ctx context.Context, id uuid.UUID) error,
) error {
	after := uuid.Nil
	for {
		ids, err := r.ListTenantIDs(ctx, after, batch)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(ctx, id); err != nil {
				return err
			}
		}
		if len(ids) < batch {
			return nil
		}
		after = ids[len(ids)-1]
	}
}
