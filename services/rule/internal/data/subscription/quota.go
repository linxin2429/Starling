package subscription

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/quota"
	domain "github.com/linxin2429/Starling/services/rule/internal/biz"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

const burst int64 = 1 << 20

func checkBudget(tx *gorm.DB, c biz.Command, now time.Time, limit int64) error {
	switch c.Method {
	case "enable", "update_subscription", "delete_subscription":
		return lockBudget(tx, c.Key.Tenant, now)
	case "create_subscription":
		if err := lockBudget(tx, c.Key.Tenant, now); err != nil {
			return err
		}
		// 与部署容量分开，未启用的订阅也占套餐名额。
		var used int64
		if err := tx.Raw(`SELECT count(*) FROM rule_subscription WHERE tenant_id=? AND deleted_at IS NULL`,
			c.Key.Tenant).Scan(&used).Error; err != nil {
			return db.MapError(err)
		}
		return domain.CheckQuota(quota.SubscriptionsPerTenant, used, limit)
	default:
		return nil
	}
}

// 订阅配置和发布准入以预算行为第一把锁，随后才锁订阅头。只读和结算不占用预算锁。
func lockBudget(tx *gorm.DB, tenant string, now time.Time) error {
	err := tx.Exec(`INSERT INTO rule_sub_budget
        (id,tenant_id,allocated,tokens,refilled_at,pending_count,pending_bytes,backpressure,
        created_at,updated_at,created_by,updated_by)
        VALUES (?,?,0,?,?,0,0,false,?,?,?,?) ON CONFLICT (tenant_id) DO NOTHING`,
		newID(now), tenant, burst, now, now, now, system, system).Error
	if err != nil {
		return db.MapError(err)
	}
	var id string
	return one(tx.Raw(`SELECT id FROM rule_sub_budget WHERE tenant_id=? FOR UPDATE`, tenant).Scan(&id))
}

func (s *Store) reserve(tx *gorm.DB, tenant string, old, current biz.Subscription, now time.Time) error {
	// 停用时仍可能保留可重新读取的索引，保留份额直至删除或显式缩小保留上限。
	before, after := int64(0), int64(0)
	if old.Owner.ID != "" {
		before = int64(old.Retention.Count)
	}
	if current.Owner.ID != "" {
		after = int64(current.Retention.Count)
	}
	if before == after && (!current.Enabled || old.Enabled) {
		return nil
	}
	maximum := s.Quotas[tenant].Entries
	delta := after - before
	res := tx.Exec(`UPDATE rule_sub_budget SET allocated=allocated+?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND allocated+?>=0 AND (?::bigint<0 OR allocated+?<=?)`,
		delta, now, system, tenant, delta, delta, delta, maximum)
	if res.Error != nil {
		return db.MapError(res.Error)
	}
	if res.RowsAffected == 0 {
		return biz.ErrQuota
	}
	return nil
}

// Acquire 通过同一租户预算锁分配跨副本短租约，崩溃后到期额度自然恢复。
func (s *Store) Acquire(ctx context.Context, k biz.Key, a biz.Actor, kind string, until time.Time) (string, error) {
	if !a.App || a.Tenant != k.Tenant || (kind != "pull" && kind != "session") {
		return "", biz.ErrDenied
	}
	now := s.now()
	limit := 8
	if kind == "session" {
		limit = 32
	}
	if !now.Before(until) || until.Sub(now) > biz.SessionTTL {
		return "", biz.ErrInvalid
	}
	id := newID(now)
	err := s.tx(ctx, k.Tenant, true, func(_ context.Context, tx *gorm.DB) error {
		if err := lockBudget(tx, k.Tenant, now); err != nil {
			return err
		}
		var used int
		if err := tx.Raw(`SELECT count(1) FROM rule_sub_slot WHERE tenant_id=? AND kind=? AND expire_at>?`,
			k.Tenant, kind, now).Scan(&used).Error; err != nil {
			return db.MapError(err)
		}
		if used >= limit {
			return biz.ErrQuota
		}
		return db.MapError(tx.Exec(`INSERT INTO rule_sub_slot
            (id,tenant_id,subscription_id,group_id,app_id,kind,expire_at,created_at,updated_at,created_by,updated_by)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)`, id, k.Tenant, k.Subscription, k.Group, a.ID, kind, until,
			now, now, actor(a), actor(a)).Error)
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// Return 按精确租约标识归还容量。失败不影响已有领取，由到期回收兜底。
func (s *Store) Return(ctx context.Context, k biz.Key, slot string) error {
	return s.tx(ctx, k.Tenant, true, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Exec(`DELETE FROM rule_sub_slot WHERE tenant_id=? AND subscription_id=?
            AND group_id=? AND id=?`, k.Tenant, k.Subscription, k.Group, slot).Error)
	})
}

func (s *Store) charge(tx *gorm.DB, k biz.Key, q Quota, cost int64, now time.Time, first bool) error {
	var b struct {
		Allocated, Tokens, PendingCount, PendingBytes int64
		RefilledAt                                    time.Time
		Backpressure                                  bool
	}
	err := one(tx.Raw(`SELECT allocated,tokens,refilled_at,pending_count,pending_bytes,backpressure
        FROM rule_sub_budget WHERE tenant_id=? FOR UPDATE`, k.Tenant).Scan(&b))
	if err != nil {
		return err
	}
	if b.Allocated <= 0 || b.Allocated > q.Entries || q.BytesPerSecond <= 0 {
		return biz.ErrQuota
	}
	limit := capacityFor(len(s.Quotas))
	if first && (b.Backpressure || b.PendingCount >= limit.count || b.PendingBytes+cost > limit.bytes) {
		return biz.ErrUnavailable
	}
	elapsed := max(0, now.Sub(b.RefilledAt))
	// 消除令牌长时间闲置时的整数乘法溢出，未满一字节的时间留待下次计算。
	window := time.Duration(burst) * time.Second / q.durationRate()
	added := int64(min(elapsed, window)) * q.BytesPerSecond / int64(time.Second)
	if elapsed >= window {
		added = burst
	}
	tokens := min(burst, b.Tokens+added)
	if tokens < cost {
		return biz.ErrQuota
	}
	refill := b.RefilledAt
	if tokens == burst {
		refill = now
	} else if added > 0 {
		refill = refill.Add(time.Duration(added) * time.Second / q.durationRate())
	}
	if first {
		b.PendingCount++
		b.PendingBytes += cost
	}
	high := limit.high(b.PendingCount, b.PendingBytes)
	return cas(tx.Exec(`UPDATE rule_sub_budget SET tokens=?,refilled_at=?,pending_count=?,pending_bytes=?,
        backpressure=?,updated_at=?,updated_by=? WHERE tenant_id=?`, tokens-cost, refill, b.PendingCount,
		b.PendingBytes, high || b.Backpressure, now, system, k.Tenant))
}

func (q Quota) durationRate() time.Duration { return time.Duration(q.BytesPerSecond) }

type capacity struct{ count, bytes int64 }

// 部署内给每个租户分配完全独立的待发布预算，跨副本共用同一行。高水位 80%，低水位 50%。
func capacityFor(tenants int) capacity {
	n := int64(max(tenants, 1))
	return capacity{count: 50000 / n, bytes: (512 << 20) / n}
}

func (c capacity) high(count, bytes int64) bool {
	return count*5 >= 4*c.count || bytes*5 >= 4*c.bytes
}

func (c capacity) releasePending(tx *gorm.DB, tenant string, cost int64, now time.Time) error {
	return cas(tx.Exec(`UPDATE rule_sub_budget SET pending_count=pending_count-1,pending_bytes=pending_bytes-?,
        backpressure=backpressure AND (2*(pending_count-1)>=? OR 2*(pending_bytes-?)>=?),
        updated_at=?,updated_by=? WHERE tenant_id=? AND pending_count>=1 AND pending_bytes>=?`,
		cost, c.count, cost, c.bytes, now, system, tenant, cost))
}
