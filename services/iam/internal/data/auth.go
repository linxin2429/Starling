package data

import (
	"context"
	"net/netip"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm/clause"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// authFailureSQL 递增库内失败计数：窗口起点为空或不晚于 windowStart 时从 1 开始并以 now 作为新窗口起点；
// 已删除或仍在锁定期内的用户不修改（无行返回）。参数：windowStart、windowStart、now、租户、用户、now。
const authFailureSQL = `UPDATE iam_user SET
  failed_login_count  = CASE WHEN failed_window_start IS NULL OR failed_window_start <= ? THEN 1
    ELSE failed_login_count + 1 END,
  failed_window_start = CASE WHEN failed_window_start IS NULL OR failed_window_start <= ? THEN ?
    ELSE failed_window_start END
WHERE tenant_id = ? AND id = ? AND deleted_at IS NULL AND (locked_until IS NULL OR locked_until <= ?)
RETURNING failed_login_count`

// authLockSQL 写库内锁定并清零失败计数。参数：锁定到期时间、租户、用户。
const authLockSQL = `UPDATE iam_user SET locked_until = ?, failed_login_count = 0, failed_window_start = NULL
WHERE tenant_id = ? AND id = ?`

// AuthRepo 实现 biz.AuthRepo：tenant 行的共享锁与 iam_user 的认证列（不递增 revision、不改 updated_at / updated_by，
// 不使管理员手里的 etag 失效，设计第 7.2 节）。全部方法只在 Transactor 的事务内工作。
type AuthRepo struct{ d *Data }

var _ biz.AuthRepo = (*AuthRepo)(nil)

// NewAuthRepo 创建认证仓储。
func NewAuthRepo(d *Data) *AuthRepo { return &AuthRepo{d: d} }

// ShareTenant 实现 biz.AuthRepo：SELECT … FROM tenant … FOR SHARE（与 DisableTenant 的 FOR UPDATE 串行）。
func (r *AuthRepo) ShareTenant(ctx context.Context, id uuid.UUID) (*biz.Tenant, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row tenantModel
	err = tx.Select(tenantColumns).Clauses(clause.Locking{Strength: clause.LockingStrengthShare}).
		Where("id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return nil, tenantNotFound(id)
	}
	if err != nil {
		return nil, wrap("共享锁定租户", err)
	}
	return tenantFromRow(&row)
}

// RecordLoginFailure 实现 biz.AuthRepo：同一事务内两条语句（递增计数；达到上限时写锁定并清零）。
func (r *AuthRepo) RecordLoginFailure(ctx context.Context, tenantID, userID uuid.UUID, now time.Time,
	p biz.LockoutPolicy,
) (*time.Time, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now = now.UTC()
	windowStart := now.Add(-p.FailureWindow)
	var counts []int32
	err = tx.Raw(authFailureSQL, windowStart, windowStart, now, tenantID, userID, now).Scan(&counts).Error
	if err != nil {
		return nil, wrap("记录登录失败", err)
	}
	if len(counts) == 0 || int(counts[0]) < p.MaxFailures {
		return nil, nil
	}
	until := now.Add(p.LockDuration)
	if err := tx.Exec(authLockSQL, until, tenantID, userID).Error; err != nil {
		return nil, wrap("锁定用户", err)
	}
	return &until, nil
}

// RecordLoginSuccess 实现 biz.AuthRepo：调用方已在锁内确认未锁定，因此同时清除已过期的 locked_until。
func (r *AuthRepo) RecordLoginSuccess(ctx context.Context, tenantID, userID uuid.UUID, now time.Time, ip netip.Addr,
	rehash string,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	cols := map[string]any{
		"failed_login_count": 0, "failed_window_start": nil, "locked_until": nil, "last_login_at": now.UTC(),
		"last_login_ip": sessionIPColumn(ip),
	}
	if rehash != "" {
		cols["password_hash"] = rehash
	}
	err = tx.Model(&userModel{}).Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, userID).
		Updates(cols).Error
	if err != nil {
		return wrap("记录登录成功", err)
	}
	return nil
}
