package data

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 会话清理的三条批量语句：先按租户选出一批行并 FOR UPDATE SKIP LOCKED——只锁 session 行、跳过正被登录 / 刷新 /
// 吊销持有的行，不与任何路径形成等待环（下一轮再处理被跳过的行）。选取放在 MATERIALIZED CTE 中只执行一次：
// 写成 id IN (SELECT … LIMIT ? FOR UPDATE SKIP LOCKED) 时规划器可能选择嵌套循环半连接、对外层每一行重扫子查询，
// LIMIT 不再限制本批行数（TestSessionCleanupRepo 守护）。
const (
	// sessionRevokeCreatedBeforeSQL 参数：租户、before、limit、revoked_at、revoke_reason、updated_at、updated_by、租户。
	sessionRevokeCreatedBeforeSQL = `WITH batch AS MATERIALIZED (
  SELECT id FROM session WHERE tenant_id = ? AND state = 'active' AND created_at < ? LIMIT ? FOR UPDATE SKIP LOCKED)
UPDATE session SET state = 'revoked', revoked_at = ?, revoke_reason = ?, revision = revision + 1, updated_at = ?,
  updated_by = ?
WHERE tenant_id = ? AND id IN (SELECT id FROM batch)`
	// sessionMarkExpiredSQL 参数：租户、now、now、limit、updated_at、updated_by、租户。
	sessionMarkExpiredSQL = `WITH batch AS MATERIALIZED (
  SELECT id FROM session WHERE tenant_id = ? AND state = 'active' AND (idle_expire_at <= ? OR absolute_expire_at <= ?)
  LIMIT ? FOR UPDATE SKIP LOCKED)
UPDATE session SET state = 'expired', revision = revision + 1, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND id IN (SELECT id FROM batch)`
	// sessionDeleteEndedSQL 参数：租户、endedBefore、limit、租户。结束时间为吊销时间，未吊销（已过期）为两个过期时间中较早者。
	sessionDeleteEndedSQL = `WITH batch AS MATERIALIZED (
  SELECT id FROM session WHERE tenant_id = ? AND state <> 'active'
    AND COALESCE(revoked_at, LEAST(idle_expire_at, absolute_expire_at)) < ?
  LIMIT ? FOR UPDATE SKIP LOCKED)
DELETE FROM session WHERE tenant_id = ? AND id IN (SELECT id FROM batch)`
)

// SessionCleanupRepo 实现 biz.SessionCleanupRepo。全部方法只在 Transactor 的事务内工作；updated_by 取 context 主体
// （清理任务为 system:iam）。
type SessionCleanupRepo struct{ d *Data }

var _ biz.SessionCleanupRepo = (*SessionCleanupRepo)(nil)

// NewSessionCleanupRepo 创建会话清理仓储。
func NewSessionCleanupRepo(d *Data) *SessionCleanupRepo { return &SessionCleanupRepo{d: d} }

// exec 在当前事务中执行一条清理语句并返回影响行数。
func (r *SessionCleanupRepo) exec(ctx context.Context, op, sql string, args ...any) (int, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	res := tx.Exec(sql, args...)
	if res.Error != nil {
		return 0, wrap(op, res.Error)
	}
	return int(res.RowsAffected), nil
}

// RevokeCreatedBefore 实现 biz.SessionCleanupRepo：revoke_reason 为 tenant_disabled，不发布 token.revoked。
func (r *SessionCleanupRepo) RevokeCreatedBefore(ctx context.Context, tenantID uuid.UUID, before, now time.Time,
	limit int,
) (int, error) {
	now = now.UTC()
	return r.exec(ctx, "吊销停用前建立的会话", sessionRevokeCreatedBeforeSQL, tenantID, before.UTC(), limit, now,
		biz.SessionRevokeTenantDisabled, now, biz.CreatedBy(ctx), tenantID)
}

// MarkExpired 实现 biz.SessionCleanupRepo。
func (r *SessionCleanupRepo) MarkExpired(ctx context.Context, tenantID uuid.UUID, now time.Time, limit int,
) (int, error) {
	now = now.UTC()
	return r.exec(ctx, "标记过期会话", sessionMarkExpiredSQL, tenantID, now, now, limit, now, biz.CreatedBy(ctx),
		tenantID)
}

// DeleteEnded 实现 biz.SessionCleanupRepo。
func (r *SessionCleanupRepo) DeleteEnded(ctx context.Context, tenantID uuid.UUID, endedBefore time.Time, limit int,
) (int, error) {
	return r.exec(ctx, "删除已结束的会话", sessionDeleteEndedSQL, tenantID, endedBefore.UTC(), limit, tenantID)
}
