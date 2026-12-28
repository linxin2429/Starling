package subscription

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Missing 只接受已复核的原始位置。组锁决定先确认还是先登记不可交付区间。
func (s *Store) Missing(ctx context.Context, k biz.Key, e biz.Entry, cause biz.GapCause) error {
	if e.Position <= 0 || cause == "" {
		return biz.ErrInvalid
	}
	err := s.tx(ctx, k.Tenant, true, func(_ context.Context, tx *gorm.DB) error {
		now := s.now()
		var st biz.Snapshot
		if err := loadSubscription(tx, k, &st, now, true); err != nil {
			return err
		}
		var r entryRow
		err := one(tx.Raw(`SELECT `+entryColumns+` FROM rule_sub_entry
            WHERE tenant_id=? AND subscription_id=? AND position=?`, k.Tenant, k.Subscription, e.Position).Scan(&r))
		if errors.Is(err, biz.ErrNotFound) && alreadyTrimmed(st.Head, e, cause) {
			return mark(tx, k, &st, biz.Span{From: e.Position, Through: e.Position}, cause, now)
		}
		if err != nil {
			return err
		}
		original, err := r.build()
		if err != nil {
			return err
		}
		if original != e {
			return biz.ErrConflict
		}
		if cause == biz.GapAge || cause == biz.GapCount {
			if st.Missing(e, now) != cause {
				return biz.ErrConflict
			}
		}
		span := biz.Span{From: e.Position, Through: e.Position}
		return mark(tx, k, &st, span, cause, now)
	})
	if err == nil {
		s.Metrics.SubGap(ctx, gapLabel(cause))
	}
	return err
}

// 缺标记时只接受已持久化在保留边界之前的空位置，不能用此分支覆盖索引证据。
func alreadyTrimmed(h biz.Head, e biz.Entry, cause biz.GapCause) bool {
	return cause == biz.GapCount && e.Position < h.Floor && e.Position <= h.Tail &&
		e == (biz.Entry{Position: e.Position})
}

func mark(tx *gorm.DB, k biz.Key, st *biz.Snapshot, span biz.Span, cause biz.GapCause, now time.Time) error {
	var ids []string
	err := tx.Raw(`SELECT id FROM rule_subscription_group WHERE tenant_id=? AND subscription_id=?
        AND deleted_at IS NULL ORDER BY id FOR UPDATE`, k.Tenant, k.Subscription).Scan(&ids).Error
	if err != nil {
		return db.MapError(err)
	}
	groups := make([]biz.Snapshot, len(ids))
	for i, id := range ids {
		k.Group = id
		if err := loadCursor(tx, k, &groups[i], true); err != nil {
			return err
		}
	}
	err = tx.Exec(`UPDATE rule_sub_entry SET state='MISSING',cause=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND subscription_id=? AND position BETWEEN ? AND ? AND state<>'MISSING'`,
		cause, now, system, k.Tenant, k.Subscription, span.From, span.Through).Error
	if err != nil {
		return db.MapError(err)
	}
	if err := earliest(tx, k, &st.Head, now); err != nil {
		return err
	}
	for i, id := range ids {
		k.Group = id
		groups[i].Head = st.Head
		if err := markGroup(tx, k, &groups[i], span, cause, now); err != nil {
			return err
		}
	}
	return nil
}

func markGroup(tx *gorm.DB, k biz.Key, st *biz.Snapshot, span biz.Span, cause biz.GapCause, now time.Time) error {
	if st.Group.Committed >= span.Through {
		return nil
	}
	q := biz.Query{Method: "missing", Key: k, Positions: []int64{span.From, span.Through}}
	st.Leases = map[int64]biz.Lease{}
	if err := loadLeases(tx, q, st, true); err != nil {
		return err
	}
	if err := loadGaps(tx, q, st); err != nil {
		return err
	}
	for _, unacked := range st.PendingSpans(span) {
		for _, r := range st.Uncovered(unacked) {
			if err := addMissing(tx, k, st, r, cause, now); err != nil {
				return err
			}
		}
	}
	return db.MapError(tx.Exec(`UPDATE rule_sub_lease SET token_hash=NULL,recipient='{}'::jsonb,
        first_at=NULL,lease_until=NULL,updated_at=?,updated_by=?
        WHERE tenant_id=? AND group_id=? AND generation=? AND position BETWEEN ? AND ?
        AND acked_at IS NULL AND token_hash IS NOT NULL`,
		now, system, k.Tenant, k.Group, st.Group.Generation, span.From, span.Through).Error)
}

func addMissing(tx *gorm.DB, k biz.Key, st *biz.Snapshot, r biz.Span, cause biz.GapCause, now time.Time) error {
	left, right := st.GapAt(r.From-1), st.GapAt(r.Through+1)
	if left != nil && left.Cause != cause {
		left = nil
	}
	if right != nil && right.Cause != cause {
		right = nil
	}
	if left == nil && right == nil {
		g := biz.Gap{
			ID: newID(now), Span: r, Cause: cause, Generation: st.Group.Generation,
			Earliest: st.Head.Earliest, Committed: st.Group.Committed, Tail: st.Head.Tail, Created: now,
		}
		if err := insertGap(tx, k, &g, system); err != nil {
			return err
		}
		st.Gaps = append(st.Gaps, g)
		return nil
	}
	if left != nil && right != nil {
		// 保持最左缺口的标识，右区间并入后留下有指向记录的处置历史。
		err := cas(tx.Exec(`UPDATE rule_sub_gap SET resolved_at=?,resolution_id=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND group_id=? AND id=? AND created_at=? AND resolved_at IS NULL`,
			now, left.ID, now, system, k.Tenant, k.Group, right.ID, right.Created))
		if err != nil {
			return err
		}
		right.Resolved = now
	}
	merged := left
	if merged == nil {
		merged = right
	}
	if left != nil {
		r.From = left.Span.From
	}
	if right != nil {
		r.Through = right.Span.Through
	}
	merged.Span = r
	return cas(tx.Exec(`UPDATE rule_sub_gap SET from_position=?,through_position=?,earliest_available=?,
        tail=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND group_id=? AND id=? AND created_at=? AND resolved_at IS NULL`,
		r.From, r.Through, st.Head.Earliest, st.Head.Tail, now, system, k.Tenant, k.Group, merged.ID, merged.Created))
}

func insertGap(tx *gorm.DB, k biz.Key, g *biz.Gap, by string) error {
	return db.MapError(tx.Exec(`INSERT INTO rule_sub_gap
        (id,tenant_id,group_id,generation,from_position,through_position,cause,earliest_available,
        last_committed,tail,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, g.ID, k.Tenant, k.Group, g.Generation, g.Span.From, g.Span.Through,
		g.Cause, g.Earliest, g.Committed, g.Tail, g.Created, g.Created, by, by).Error)
}

func advanceGaps(tx *gorm.DB, tr *transition) error {
	k := tr.cmd.Key
	err := tx.Exec(`UPDATE rule_sub_gap SET resolved_at=?,resolution_id=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND group_id=? AND generation=? AND resolved_at IS NULL`,
		tr.now, tr.ref, tr.now, tr.by, k.Tenant, k.Group, tr.old.Group.Generation).Error
	if err != nil {
		return db.MapError(err)
	}
	for i := range tr.next.Gaps {
		if err := insertGap(tx, k, &tr.next.Gaps[i], tr.by); err != nil {
			return err
		}
	}
	return nil
}

func gapLabel(c biz.GapCause) string {
	switch c {
	case biz.GapAge, biz.GapCount:
		return "retention"
	case biz.GapEvicted:
		return "evicted"
	case biz.GapRestore:
		return "restore"
	case biz.GapRevoked:
		return "epoch"
	default:
		return "invalid"
	}
}
