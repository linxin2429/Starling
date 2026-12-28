package subscription

import (
	"context"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

func issue(tx *gorm.DB, tr *transition) error {
	t := tr.next.Ticket
	recipient, err := encode(t.Actor)
	if err != nil {
		return err
	}
	return db.MapError(tx.Exec(`INSERT INTO rule_sub_ticket
        (id,tenant_id,subscription_id,group_id,token_hash,source_hash,recipient,
        revision,group_revision,generation,expire_at,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?::jsonb,?,?,?,?,?,?,?,?)`,
		t.ID, t.Key.Tenant, t.Key.Subscription, t.Key.Group, t.Token[:], t.Source[:], recipient, t.Revision,
		t.ACL, t.Generation, t.Expires, tr.now, tr.now, tr.by, tr.by).Error)
}

func redeem(tx *gorm.DB, tr *transition) error {
	t := tr.next.Ticket
	return cas(tx.Exec(`UPDATE rule_sub_ticket SET consumed_at=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND subscription_id=? AND group_id=? AND id=? AND token_hash=?
        AND consumed_at IS NULL AND expire_at>? AND revision=? AND group_revision=? AND generation=?`,
		tr.now, tr.now, tr.by, t.Key.Tenant, t.Key.Subscription, t.Key.Group, t.ID, t.Token[:],
		tr.now, t.Revision, t.ACL, t.Generation))
}

func invalidateTickets(tx *gorm.DB, tr *transition, all bool) error {
	k := tr.cmd.Key
	query := `UPDATE rule_sub_ticket SET consumed_at=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND subscription_id=? AND consumed_at IS NULL`
	args := []any{tr.now, tr.now, tr.by, k.Tenant, k.Subscription}
	if !all {
		query += " AND group_id=?"
		args = append(args, k.Group)
	}
	return db.MapError(tx.Exec(query, args...).Error)
}

// 仅按位置升序写发生变化的行。旧代和过期存根由维护器分批回收。
func saveLeases(tx *gorm.DB, tr *transition) error {
	for _, pos := range slices.Sorted(maps.Keys(tr.next.Leases)) {
		l := tr.next.Leases[pos]
		if l == tr.old.Leases[pos] {
			continue
		}
		if err := saveLease(tx, tr, l); err != nil {
			return err
		}
	}
	return nil
}

func saveLease(tx *gorm.DB, tr *transition, l biz.Lease) error {
	k := tr.cmd.Key
	recipient, err := encode(l.Recipient)
	if err != nil {
		return err
	}
	var token []byte
	if l.Token != (biz.Hash{}) {
		token = l.Token[:]
	}
	return cas(tx.Exec(`INSERT INTO rule_sub_lease
        (id,tenant_id,group_id,generation,position,attempt,group_revision,recipient,delivery_count,
        failures,token_hash,first_at,lease_until,visible_at,acked_at,stub_until,
        created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?::jsonb,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT (tenant_id,group_id,generation,position) DO UPDATE SET
        attempt=excluded.attempt,group_revision=excluded.group_revision,recipient=excluded.recipient,
        delivery_count=excluded.delivery_count,failures=excluded.failures,token_hash=excluded.token_hash,
        first_at=excluded.first_at,lease_until=excluded.lease_until,visible_at=excluded.visible_at,
        acked_at=excluded.acked_at,stub_until=excluded.stub_until,updated_at=excluded.updated_at,
        updated_by=excluded.updated_by WHERE rule_sub_lease.attempt=?`,
		newID(tr.now), k.Tenant, k.Group, tr.next.Group.Generation, l.Position, l.Attempt, l.ACL, recipient,
		l.Count, l.Failures, token, nullable(l.First), nullable(l.Until), nullable(l.Visible), nullable(l.Acked),
		nullable(l.StubUntil), tr.now, tr.now, tr.by, tr.by, tr.old.Leases[l.Position].Attempt))
}

// Release 仅撤销同一原授权代次中确已失权的凭据，保留其他授权、否定确认延迟和已确认高位。
func (s *Store) Release(ctx context.Context, k biz.Key, who biz.Actor, revoked biz.Revocation) error {
	if who.Tenant != k.Tenant || !who.App || who.KeyRef == "" || who.AppRevision <= 0 || !who.Epochs.Valid() {
		return biz.ErrDenied
	}
	// 续验原连接时必须匹配完整代次，避免过时的撤权信号误伤重新授权后的新租约。
	match, err := encode(who)
	if err != nil {
		return err
	}
	return s.tx(ctx, k.Tenant, true, func(_ context.Context, tx *gorm.DB) error {
		var st biz.Snapshot
		if err := loadSubscription(tx, k, &st, s.now(), true); err != nil {
			return err
		}
		if err := loadCursor(tx, k, &st, true); err != nil {
			return err
		}
		now := s.now()
		if revoked.Leases {
			if err := releaseGrants(tx, k, match, st.Group.Generation, now); err != nil {
				return err
			}
		}
		if !revoked.Tickets {
			return nil
		}
		return db.MapError(tx.Exec(`UPDATE rule_sub_ticket SET consumed_at=?,updated_by=?,updated_at=?
            WHERE tenant_id=? AND group_id=? AND recipient @> ?::jsonb
            AND consumed_at IS NULL`, now, system, now, k.Tenant, k.Group, match).Error)
	})
}

func releaseGrants(tx *gorm.DB, k biz.Key, match string, generation int64, now time.Time) error {
	return db.MapError(tx.Exec(`UPDATE rule_sub_lease SET recipient='{}'::jsonb,token_hash=NULL,
        first_at=NULL,lease_until=NULL,updated_at=?,updated_by=?
        WHERE tenant_id=? AND group_id=? AND generation=? AND acked_at IS NULL AND lease_until>?
        AND recipient @> ?::jsonb`,
		now, system, k.Tenant, k.Group, generation, now, match).Error)
}
