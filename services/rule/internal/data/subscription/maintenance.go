package subscription

import (
	"context"
	"errors"
	"maps"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Sweep 对该租户逐个订阅做有界清扫；不可从删除行数推导客户确认水位。
func (s *Store) Sweep(ctx context.Context, tenant string) error {
	if err := s.late(ctx, tenant); err != nil {
		return err
	}
	var ids []string
	err := s.tx(ctx, tenant, false, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Raw(`SELECT h.subscription_id FROM rule_sub_head h
            JOIN rule_subscription s ON s.tenant_id=h.tenant_id AND s.id=h.subscription_id
            WHERE h.tenant_id=? AND EXISTS (SELECT 1 FROM rule_sub_entry e
            WHERE e.tenant_id=h.tenant_id AND e.subscription_id=h.subscription_id AND e.state<>'INDEXING'
            AND (e.expire_at<=? OR e.position<h.retention_floor OR s.deleted_at IS NOT NULL))
            ORDER BY h.updated_at,h.subscription_id LIMIT 64`, tenant, s.now()).Scan(&ids).Error)
	})
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := s.prune(ctx, biz.Key{Tenant: tenant, Subscription: id}); err != nil {
			return err
		}
	}
	if err := s.expire(ctx, tenant); err != nil {
		return err
	}
	if err := s.recheck(ctx, tenant); err != nil {
		return err
	}
	return s.tx(ctx, tenant, true, func(_ context.Context, tx *gorm.DB) error { return cleanup(tx, tenant, s.now()) })
}

type lost struct {
	Position int64
	Cause    biz.GapCause
}

func (s *Store) prune(ctx context.Context, k biz.Key) error {
	var changes []biz.GapCause
	err := s.tx(ctx, k.Tenant, true, func(_ context.Context, tx *gorm.DB) error {
		now := s.now()
		var st biz.Snapshot
		if err := loadSubscription(tx, k, &st, now, true); err != nil {
			if errors.Is(err, biz.ErrNotFound) {
				return dropEntries(tx, k, 0, true)
			}
			return err
		}
		var rows []lost
		err := tx.Raw(`SELECT position,CASE WHEN position<? THEN 'COUNT' ELSE 'AGE' END AS cause
            FROM rule_sub_entry WHERE tenant_id=? AND subscription_id=? AND state='AVAILABLE'
            AND (position<? OR expire_at<=?) ORDER BY position LIMIT 1000`,
			st.Head.Floor, k.Tenant, k.Subscription, st.Head.Floor, now).Scan(&rows).Error
		if err != nil {
			return db.MapError(err)
		}
		changes, err = markSpans(tx, k, &st, rows, now)
		if err != nil {
			return err
		}
		return trim(tx, k, st.Head, now)
	})
	if err == nil {
		for _, cause := range changes {
			s.Metrics.SubGap(ctx, gapLabel(cause))
		}
	}
	return err
}

func markSpans(tx *gorm.DB, k biz.Key, st *biz.Snapshot, rows []lost, now time.Time) ([]biz.GapCause, error) {
	var changes []biz.GapCause
	for len(rows) > 0 {
		n := spanSize(rows)
		span := biz.Span{From: rows[0].Position, Through: rows[n-1].Position}
		if err := mark(tx, k, st, span, rows[0].Cause, now); err != nil {
			return nil, err
		}
		changes = append(changes, rows[0].Cause)
		rows = rows[n:]
	}
	return changes, nil
}

func spanSize(rows []lost) int {
	for i := 1; i < len(rows); i++ {
		if rows[i].Position != rows[i-1].Position+1 || rows[i].Cause != rows[0].Cause {
			return i
		}
	}
	return len(rows)
}

func trim(tx *gorm.DB, k biz.Key, h biz.Head, now time.Time) error {
	var floor int64
	err := tx.Raw(`SELECT COALESCE(min(position),?::bigint) FROM rule_sub_entry
        WHERE tenant_id=? AND subscription_id=? AND state<>'MISSING'`,
		h.Tail+1, k.Tenant, k.Subscription).Scan(&floor).Error
	if err != nil {
		return db.MapError(err)
	}
	floor = max(h.Floor, floor)
	err = cas(tx.Exec(`UPDATE rule_sub_head SET retention_floor=?,updated_at=?,updated_by=?,revision=revision+1
        WHERE tenant_id=? AND subscription_id=?`, floor, now, system, k.Tenant, k.Subscription))
	if err != nil {
		return err
	}
	// 旧标记登记后，可能有新建组或回退到该位置的新代。订阅锁下为同批待清索引
	// 再次核对所有组，保留原始原因，已经确认和已经登记的区间均不重复记账。
	var rows []lost
	err = tx.Raw(`SELECT position,cause FROM rule_sub_entry
	  WHERE tenant_id=? AND subscription_id=? AND position<? AND state='MISSING'
	  ORDER BY position LIMIT 1000`, k.Tenant, k.Subscription, floor).Scan(&rows).Error
	if err != nil {
		return db.MapError(err)
	}
	if len(rows) == 0 {
		return nil
	}
	h.Floor = floor
	if _, err = markSpans(tx, k, &biz.Snapshot{Head: h}, rows, now); err != nil {
		return err
	}
	return dropEntries(tx, k, floor, false)
}

func dropEntries(tx *gorm.DB, k biz.Key, floor int64, deleted bool) error {
	return db.MapError(tx.Exec(`DELETE FROM rule_sub_entry WHERE tenant_id=? AND subscription_id=?
        AND id IN (SELECT id FROM rule_sub_entry WHERE tenant_id=? AND subscription_id=?
        AND (? OR (position<? AND state='MISSING')) ORDER BY position LIMIT 1000)`,
		k.Tenant, k.Subscription, k.Tenant, k.Subscription, deleted, floor).Error)
}

func cleanup(tx *gorm.DB, tenant string, now time.Time) error {
	for _, task := range []struct {
		table, condition string
		until            time.Time
	}{
		{"rule_sub_request", "created_at<=?", now.Add(-24 * time.Hour)},
		{"rule_sub_ticket", "expire_at<=?", now.Add(-5 * time.Minute)},
		{"rule_sub_slot", "expire_at<=?", now},
		{"rule_sub_dispatch", "completed_at<=?", now.Add(-30 * 24 * time.Hour)},
	} {
		query := "DELETE FROM " + task.table + " WHERE tenant_id=? AND id IN (SELECT id FROM " + task.table +
			" WHERE tenant_id=? AND " + task.condition + " LIMIT 1000 FOR UPDATE SKIP LOCKED)"
		if err := tx.Exec(query, tenant, tenant, task.until).Error; err != nil {
			return db.MapError(err)
		}
	}
	return db.MapError(tx.Exec(`DELETE FROM rule_sub_lease WHERE tenant_id=? AND id IN (
        SELECT l.id FROM rule_sub_lease l
        JOIN rule_subscription_group g ON g.tenant_id=l.tenant_id AND g.id=l.group_id
        JOIN rule_group_cursor c ON c.tenant_id=g.tenant_id AND c.group_id=g.id
        WHERE l.tenant_id=? AND (g.deleted_at IS NOT NULL OR c.generation<>l.generation OR
        (l.position<=c.committed AND l.acked_at IS NOT NULL AND (l.stub_until IS NULL OR l.stub_until<=?)))
        LIMIT 1000 FOR UPDATE OF l SKIP LOCKED)`, tenant, tenant, now).Error)
}

// 即使客户不再 pull，第十次超时也须落库。候选只作定位，在锁内重新检查租期、代次和缺口。
func (s *Store) expire(ctx context.Context, tenant string) error {
	var rows []holder
	err := s.tx(ctx, tenant, false, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Raw(`SELECT DISTINCT g.subscription_id,l.group_id
		FROM rule_sub_lease l JOIN rule_subscription_group g ON g.tenant_id=l.tenant_id AND g.id=l.group_id
		JOIN rule_group_cursor c ON c.tenant_id=l.tenant_id AND c.group_id=l.group_id
		WHERE l.tenant_id=? AND l.acked_at IS NULL AND l.lease_until<=? AND g.deleted_at IS NULL
		AND c.generation=l.generation AND l.position>c.committed AND l.position<=c.issued
		ORDER BY g.subscription_id,l.group_id LIMIT 64`, tenant, s.now()).Scan(&rows).Error)
	})
	if err != nil {
		return err
	}
	for _, row := range rows {
		k := biz.Key{Tenant: tenant, Subscription: row.SubscriptionID, Group: row.GroupID}
		err = s.tx(ctx, tenant, true, func(ctx context.Context, tx *gorm.DB) error {
			q := biz.Query{Key: k, Method: "pull"}
			st, err := s.load(ctx, tx, q, true)
			if err != nil {
				return err
			}
			old := *st
			old.Leases = maps.Clone(st.Leases)
			now := s.now()
			st.ExpireLeases(now)
			return saveGroup(tx, &transition{old: &old, next: st, cmd: biz.Command{Query: q}, now: now, by: system})
		})
		if err != nil && !errors.Is(err, biz.ErrNotFound) {
			return err
		}
	}
	return nil
}

type holder struct {
	SubscriptionID, GroupID, Recipient string
}

// 逐页核对活跃凭据。稳定排序避免繁忙组长期占据首批、令其他组失权后无法释放。
func (s *Store) recheck(ctx context.Context, tenant string) error {
	var after holder
	var firstErr error
	for {
		rows, err := s.holders(ctx, tenant, after)
		if err != nil {
			return err
		}
		for _, row := range rows {
			k := biz.Key{Tenant: tenant, Subscription: row.SubscriptionID, Group: row.GroupID}
			var who biz.Actor
			if err := decode(row.Recipient, &who); err != nil {
				return err
			}
			if err := s.recheckApp(ctx, k, who); err != nil && firstErr == nil {
				firstErr = err
			}
			after = row
		}
		if len(rows) < 64 {
			return firstErr
		}
	}
}

func (s *Store) holders(ctx context.Context, tenant string, after holder) ([]holder, error) {
	var rows []holder
	err := s.tx(ctx, tenant, false, func(_ context.Context, tx *gorm.DB) error {
		query := `SELECT DISTINCT g.subscription_id,l.group_id,l.recipient::text AS recipient
     FROM rule_sub_lease l JOIN rule_subscription_group g ON g.tenant_id=l.tenant_id AND g.id=l.group_id
     JOIN rule_group_cursor c ON c.tenant_id=l.tenant_id AND c.group_id=l.group_id
     WHERE l.tenant_id=? AND l.acked_at IS NULL AND l.lease_until>? AND g.deleted_at IS NULL
     AND c.generation=l.generation`
		args := []any{tenant, s.now()}
		if after.GroupID != "" {
			query += " AND (l.group_id,l.recipient::text)>(?,?)"
			args = append(args, after.GroupID, after.Recipient)
		}
		return db.MapError(tx.Raw(query+" ORDER BY l.group_id,l.recipient::text LIMIT 64", args...).Scan(&rows).Error)
	})
	return rows, err
}

func (s *Store) recheckApp(ctx context.Context, k biz.Key, who biz.Actor) error {
	st, err := s.Get(ctx, biz.Query{Key: k, Method: "get"})
	if err != nil {
		return err
	}
	_, err = s.Authority.Check(ctx, who, st.Sub.Permissions("rule:subscriptionGroup:pull"))
	if errorx.IsReason(err, biz.ErrDenied.Reason()) {
		return s.Release(ctx, k, who, biz.Revocation{Leases: true})
	}
	return err
}

// late 只结算首次达到期限且仍处于索引阶段的动作，进程重启或终态提交不会再次计数。
func (s *Store) late(ctx context.Context, tenant string) error {
	var times []time.Time
	now := s.now()
	err := s.tx(ctx, tenant, true, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Raw(`UPDATE rule_sub_dispatch SET index_slo_at=?,index_slo_met=false,
       updated_at=?,updated_by=?
       WHERE tenant_id=? AND id IN (SELECT id FROM rule_sub_dispatch
       WHERE tenant_id=? AND state='INDEXING' AND index_slo_at IS NULL AND accepted_at<?
       ORDER BY accepted_at,id LIMIT 1000 FOR UPDATE SKIP LOCKED) RETURNING accepted_at`,
			now, now, system, tenant, tenant, now.Add(-2*time.Second)).Scan(&times).Error)
	})
	if err != nil {
		return err
	}
	for _, at := range times {
		s.Metrics.SubIndex(ctx, "timeout", now.Sub(at))
	}
	return nil
}
