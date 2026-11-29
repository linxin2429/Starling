package biz

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// 本文件实现过期访问密钥的保留期清理（设计文档第 7.4 节，T5）：过期超过 AccessKeyRetentionAfterExpiry 的密钥由
// leader 后台组件逐租户分批删除。清理属于保留期维护，不审计、不发事件。

// accessKeyCleanupBatch 是每批删除的密钥数；accessKeyCleanupTenantPage 是遍历租户的页大小。
const (
	accessKeyCleanupBatch      = 1000
	accessKeyCleanupTenantPage = 500
)

// AccessKeyCleaner 删除过期超过保留期的访问密钥。
type AccessKeyCleaner struct {
	tx      Transactor
	tenants TenantReader
	keys    AccessKeyRepo
	metrics AccessKeyCleanupMetrics
	clock   Clock
}

// NewAccessKeyCleaner 构造过期访问密钥清理器。
func NewAccessKeyCleaner(tx Transactor, tenants TenantReader, keys AccessKeyRepo, metrics AccessKeyCleanupMetrics,
	clock Clock,
) *AccessKeyCleaner {
	return &AccessKeyCleaner{tx: tx, tenants: tenants, keys: keys, metrics: metrics, clock: clock}
}

// CleanupExpired 逐租户分批删除过期超过 AccessKeyRetentionAfterExpiry 的访问密钥；返回删除总数、失败的租户数与最后一个错误
// （单个租户失败不影响其他租户；ctx 取消时返回 ctx.Err()）。
func (c *AccessKeyCleaner) CleanupExpired(ctx context.Context) (deleted, failed int, err error) {
	before := c.clock.Now().Add(-AccessKeyRetentionAfterExpiry)
	var lastErr error
	walkErr := ForEachTenant(ctx, c.tenants, accessKeyCleanupTenantPage, func(ctx context.Context, id uuid.UUID) error {
		n, err := c.cleanupTenant(ctx, id, before)
		deleted += n
		if err != nil {
			// ctx 取消导致的失败不算租户失败，停止遍历。
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			failed++
			lastErr = fmt.Errorf("清理租户 %s 的过期访问密钥: %w", id, err)
		}
		return nil
	})
	// 已提交的删除无论本轮是否中断都计入指标。
	if deleted > 0 {
		c.metrics.ExpiredAccessKeysDeleted(deleted)
	}
	if walkErr != nil {
		return deleted, failed, walkErr
	}
	return deleted, failed, lastErr
}

// cleanupTenant 在租户内逐批删除（每批一个事务），某批删除数不足一批时结束；返回已提交的删除数。
func (c *AccessKeyCleaner) cleanupTenant(ctx context.Context, tenantID uuid.UUID, before time.Time) (int, error) {
	total := 0
	for {
		var n int
		err := c.tx.InTx(ctx, tenantID, func(ctx context.Context) error {
			var err error
			n, err = c.keys.DeleteExpiredAccessKeys(ctx, tenantID, before, accessKeyCleanupBatch)
			return err
		})
		if err != nil {
			return total, err
		}
		total += n
		if n < accessKeyCleanupBatch {
			return total, nil
		}
	}
}
