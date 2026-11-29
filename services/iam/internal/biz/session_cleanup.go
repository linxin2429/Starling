package biz

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// 本文件实现会话清理（设计第 6.3 节，leader cleanup.iam）：逐个租户依次执行三步——停用租户中建立于停用之前的会话
// 置为 revoked(tenant_disabled)（不发 token.revoked：apigw 按 tenant.disabled 封禁整个租户）、已过期的 active 会话
// 落为 expired、结束超过保留期的会话删除。每批一个短事务（≤ AuthSessionCleanupBatch 行，FOR UPDATE SKIP LOCKED），
// 每批之前校验 leader 租约（fencing）。

// sessionCleanupTenantBatch 是遍历租户时每次读取的租户 ID 数。
const sessionCleanupTenantBatch = 500

// SessionCleanerDeps 是会话清理的依赖。
type SessionCleanerDeps struct {
	Tx      Transactor
	Tenants TenantReader
	Repo    SessionCleanupRepo
	Metrics SessionCleanupMetrics
	Clock   Clock
	// RetentionAfterEnd 为会话结束（吊销或过期）后的保留时长，超过后删除。
	RetentionAfterEnd time.Duration
}

// SessionCleaner 清理会话（只由 leader 执行）。
type SessionCleaner struct{ d SessionCleanerDeps }

// NewSessionCleaner 创建会话清理；Metrics 为 nil 时不记录指标。
func NewSessionCleaner(d SessionCleanerDeps) *SessionCleaner {
	if d.Metrics == nil {
		d.Metrics = noopMetrics{}
	}
	return &SessionCleaner{d: d}
}

// SessionCleanupStats 是一轮清理的结果：三步各自处理的会话数与失败的租户数。
type SessionCleanupStats struct {
	Revoked, Expired, Deleted, FailedTenants int
}

// Changed 判断本轮是否改动了会话。
func (s SessionCleanupStats) Changed() bool { return s.Revoked+s.Expired+s.Deleted > 0 }

// sessionCleanupAbort 标记 guard 的错误：本轮立即结束、不计入失败租户；RunOnce 返回其中的原始错误。
type sessionCleanupAbort struct{ err error }

func (e *sessionCleanupAbort) Error() string { return e.err.Error() }

// RunOnce 清理全部租户一轮，以 system:iam 为操作者。guard 在每批之前调用（leader 租约校验），出错立即结束本轮并
// 返回该错误；单个租户的错误（读租户、某一步的事务）计入 FailedTenants 后继续下一个租户，返回最后一个租户错误
// （含租户 ID）。ctx 已取消（失去 leader 或进程退出）时立即结束本轮并返回 nil 错误，因取消而失败的租户不计入
// FailedTenants。
func (c *SessionCleaner) RunOnce(ctx context.Context, guard func(context.Context) error,
) (SessionCleanupStats, error) {
	ctx = SystemContext(ctx, "iam")
	var (
		stats   SessionCleanupStats
		lastErr error
	)
	err := ForEachTenant(ctx, c.d.Tenants, sessionCleanupTenantBatch, func(ctx context.Context, id uuid.UUID) error {
		err := c.cleanTenant(ctx, id, guard, &stats)
		var abort *sessionCleanupAbort
		switch {
		case errors.As(err, &abort):
			return abort.err
		case err != nil && ctx.Err() != nil:
			// 处理中途被取消导致的失败是中断而非租户失败：结束遍历、不计入 FailedTenants。
			return err
		case err != nil:
			stats.FailedTenants++
			lastErr = fmt.Errorf("清理租户 %s: %w", id, err)
		}
		return nil
	})
	select {
	case <-ctx.Done():
		// 失去 leader 或进程退出不是失败：本轮中断，下次当选后重新开始。
		return stats, nil
	default:
	}
	if err != nil {
		return stats, err
	}
	return stats, lastErr
}

// cleanTenant 依次执行一个租户的三步。
func (c *SessionCleaner) cleanTenant(ctx context.Context, tid uuid.UUID, guard func(context.Context) error,
	stats *SessionCleanupStats,
) error {
	t, err := c.d.Tenants.GetTenant(ctx, tid)
	if err != nil {
		return err
	}
	now := c.d.Clock.Now()
	if snb := t.SessionsNotBefore; snb != nil {
		before := snb.Add(AuthSessionsNotBeforeSkew)
		err := c.sessionBatches(ctx, tid, guard, func(ctx context.Context) (int, error) {
			return c.d.Repo.RevokeCreatedBefore(ctx, tid, before, now, AuthSessionCleanupBatch)
		}, func(n int) {
			stats.Revoked += n
			c.d.Metrics.SessionsRevoked(SessionRevokeTenantDisabled, n)
		})
		if err != nil {
			return err
		}
	}
	err = c.sessionBatches(ctx, tid, guard, func(ctx context.Context) (int, error) {
		return c.d.Repo.MarkExpired(ctx, tid, now, AuthSessionCleanupBatch)
	}, func(n int) { stats.Expired += n })
	if err != nil {
		return err
	}
	endedBefore := now.Add(-c.d.RetentionAfterEnd)
	return c.sessionBatches(ctx, tid, guard, func(ctx context.Context) (int, error) {
		return c.d.Repo.DeleteEnded(ctx, tid, endedBefore, AuthSessionCleanupBatch)
	}, func(n int) { stats.Deleted += n })
}

// sessionBatches 循环执行一步：每批之前调用 guard，每批一个租户事务；committed 在每批提交后收到该批的行数；
// 一批的行数小于批量时结束。
func (c *SessionCleaner) sessionBatches(ctx context.Context, tid uuid.UUID, guard func(context.Context) error,
	step func(ctx context.Context) (int, error), committed func(n int),
) error {
	for {
		if err := guard(ctx); err != nil {
			return &sessionCleanupAbort{err: err}
		}
		var n int
		err := c.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
			var err error
			n, err = step(ctx)
			return err
		})
		if err != nil {
			return err
		}
		if n > 0 {
			committed(n)
		}
		if n < AuthSessionCleanupBatch {
			return nil
		}
	}
}
