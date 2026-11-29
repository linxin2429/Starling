package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// PolicyRepo 实现 biz.SecurityPolicyRepo：写入 tenant_setting.security_policy（加锁与读取复用 VersionRepo.LockTenantSetting
// 与 PolicyReader）。
type PolicyRepo struct{ d *Data }

var _ biz.SecurityPolicyRepo = (*PolicyRepo)(nil)

// NewPolicyRepo 创建安全策略写仓储。
func NewPolicyRepo(d *Data) *PolicyRepo { return &PolicyRepo{d: d} }

// UpdateSecurityPolicy 实现 biz.SecurityPolicyRepo：写入完整策略、revision + 1，返回新的 revision 与 updated_at。
// 必须在该租户的事务内调用；设置行不存在（含 RLS 不可见）返回 ErrTenantNotFound；编码超过 16 KiB 返回
// SECURITY_POLICY_INVALID（field security_policy）。
func (r *PolicyRepo) UpdateSecurityPolicy(ctx context.Context, tenantID uuid.UUID, p *biz.SecurityPolicy,
) (int64, time.Time, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, time.Time{}, err
	}
	raw, err := EncodePolicy(p)
	if err != nil {
		return 0, time.Time{}, err
	}
	var row tenantSettingModel
	res := tx.Model(&row).Clauses(returning("revision", "updated_at")).Where("tenant_id = ?", tenantID).
		Updates(map[string]any{
			"security_policy": string(raw), "revision": gorm.Expr("revision + 1"), "updated_at": r.d.now(),
			"updated_by": biz.CreatedBy(ctx),
		})
	if res.Error != nil {
		return 0, time.Time{}, wrap("更新安全策略", res.Error)
	}
	if res.RowsAffected == 0 {
		return 0, time.Time{}, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	return row.Revision, row.UpdatedAt, nil
}
