package subscription

import (
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

func (s *Store) createSubscription(tx *gorm.DB, tr *transition) error {
	sub, k := tr.next.Sub, tr.cmd.Key
	sources, err := encode(sub.Sources)
	if err != nil {
		return err
	}
	fields, err := encode(sub.Fields)
	if err != nil {
		return err
	}
	err = tx.Exec(`INSERT INTO rule_subscription
        (id,tenant_id,display_name,sources,fields,schema_revision,retention_us,max_messages,enabled,owner_auth,
        revision,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?::jsonb,?::jsonb,?,?,?,false,'{}'::jsonb,1,?,?,?,?)`,
		sub.ID, k.Tenant, sub.DisplayName, sources, fields, sub.Schema, sub.Retention.Duration.Microseconds(),
		sub.Retention.Count, sub.Created, sub.Updated, tr.by, tr.by).Error
	if err != nil {
		return db.MapError(err)
	}
	return db.MapError(tx.Exec(`INSERT INTO rule_sub_head
        (id,tenant_id,subscription_id,tail,retention_floor,stream_epoch,stream_created_ns,revision,
        created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,0,1,?,0,1,?,?,?,?)`,
		newID(tr.now), k.Tenant, sub.ID, s.Epoch, tr.now, tr.now, tr.by, tr.by).Error)
}

func (s *Store) updateSubscription(tx *gorm.DB, tr *transition) error {
	old, next := tr.old.Sub, tr.next.Sub
	k := tr.cmd.Key
	var deleted *time.Time
	if tr.cmd.Method == "delete_subscription" {
		deleted = &tr.now
		next.Owner = biz.Actor{}
	}
	if err := s.reserve(tx, k.Tenant, old, next, tr.now); err != nil {
		return err
	}
	owner, err := encode(next.Owner)
	if err != nil {
		return err
	}
	err = cas(tx.Exec(`UPDATE rule_subscription SET display_name=?,retention_us=?,max_messages=?,enabled=?,
        owner_auth=?::jsonb,revision=?,updated_at=?,updated_by=?,deleted_at=?
        WHERE tenant_id=? AND id=? AND revision=? AND deleted_at IS NULL`,
		next.DisplayName, next.Retention.Duration.Microseconds(), next.Retention.Count, next.Enabled,
		owner, next.Revision, next.Updated, tr.by, deleted, k.Tenant, k.Subscription, old.Revision))
	if err != nil {
		return err
	}
	if tr.cmd.Method == "enable" && !old.Enabled {
		if err := s.bindEpoch(tx, k, tr.now); err != nil {
			return err
		}
	}
	if tr.cmd.Method == "disable" || deleted != nil {
		if err := invalidateTickets(tx, tr, true); err != nil {
			return err
		}
	}
	if tr.next.Head.Floor > tr.old.Head.Floor {
		if err := cas(tx.Exec(`UPDATE rule_sub_head SET retention_floor=?,revision=revision+1,updated_at=?,updated_by=?
            WHERE tenant_id=? AND subscription_id=?`,
			tr.next.Head.Floor, tr.now, tr.by, k.Tenant, k.Subscription)); err != nil {
			return err
		}
	}
	if next.Retention.Duration < old.Retention.Duration {
		return shorten(tx, tr)
	}
	return nil
}

func shorten(tx *gorm.DB, tr *transition) error {
	k := tr.cmd.Key
	// 已存在的位置和未发布待办都只允许缩短。原消息体不变，PG 额外收紧的是实际可交付时间。
	for _, table := range []string{"rule_sub_dispatch", "rule_sub_entry"} {
		err := tx.Exec("UPDATE "+table+` SET expire_at=created_at+?::bigint*interval '1 microsecond',
            updated_at=?,updated_by=? WHERE tenant_id=? AND subscription_id=?
            AND expire_at>created_at+?::bigint*interval '1 microsecond'`,
			tr.next.Sub.Retention.Duration.Microseconds(), tr.now, tr.by, k.Tenant, k.Subscription,
			tr.next.Sub.Retention.Duration.Microseconds()).Error
		if err != nil {
			return db.MapError(err)
		}
	}
	return nil
}

func createGroup(tx *gorm.DB, tr *transition) error {
	g, k := tr.next.Group, tr.cmd.Key
	err := tx.Exec(`INSERT INTO rule_subscription_group (id,tenant_id,subscription_id,display_name,
        start_mode,lease_us,max_inflight,revision,group_revision,paused,poison,
        created_at,updated_at,created_by,updated_by) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		g.ID, k.Tenant, k.Subscription, g.DisplayName, g.Start, g.Lease.Microseconds(), g.Window,
		g.Revision, g.ACL, g.Paused, g.Poison, g.Created, g.Updated, tr.by, tr.by).Error
	if err != nil {
		return db.MapError(err)
	}
	err = tx.Exec(`INSERT INTO rule_group_cursor (id,tenant_id,group_id,generation,anchor,
        committed,issued,read_floor,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`, newID(tr.now), k.Tenant, g.ID, g.Generation, g.Anchor,
		g.Committed, g.Issued, g.ReadFloor, tr.now, tr.now, tr.by, tr.by).Error
	if err != nil {
		return db.MapError(err)
	}
	return addMembers(tx, tr)
}

func addMembers(tx *gorm.DB, tr *transition) error {
	for _, id := range tr.next.Group.Apps {
		err := tx.Exec(`INSERT INTO rule_group_member
            (id,tenant_id,group_id,app_id,created_at,updated_at,created_by,updated_by)
            VALUES (?,?,?,?,?,?,?,?)`, newID(tr.now), tr.cmd.Key.Tenant, tr.next.Group.ID, id,
			tr.now, tr.now, tr.by, tr.by).Error
		if err != nil {
			return db.MapError(err)
		}
	}
	return nil
}

func saveGroup(tx *gorm.DB, tr *transition) error {
	g, old := tr.next.Group, tr.old.Group
	k := tr.cmd.Key
	var deleted *time.Time
	if tr.cmd.Method == "delete_group" {
		deleted = &tr.now
	}
	if old.Revision != g.Revision || old.Paused != g.Paused || old.Poison != g.Poison {
		err := cas(tx.Exec(`UPDATE rule_subscription_group SET display_name=?,lease_us=?,max_inflight=?,
            revision=?,group_revision=?,paused=?,poison=?,updated_at=?,updated_by=?,deleted_at=?
            WHERE tenant_id=? AND subscription_id=? AND id=? AND revision=? AND deleted_at IS NULL`,
			g.DisplayName, g.Lease.Microseconds(), g.Window, g.Revision, g.ACL, g.Paused, g.Poison, g.Updated, tr.by,
			deleted, k.Tenant, k.Subscription, k.Group, old.Revision))
		if err != nil {
			return err
		}
		if err := invalidateTickets(tx, tr, false); err != nil {
			return err
		}
	}
	if old.ACL != g.ACL || deleted != nil {
		if err := resetMembers(tx, tr, deleted != nil); err != nil {
			return err
		}
	}
	if old.Generation != g.Generation || old.Committed != g.Committed || old.Issued != g.Issued {
		err := cas(tx.Exec(`UPDATE rule_group_cursor SET generation=?,anchor=?,committed=?,issued=?,
            updated_at=?,updated_by=? WHERE tenant_id=? AND group_id=? AND generation=?
            AND committed=? AND issued=?`, g.Generation, g.Anchor, g.Committed, g.Issued, tr.now, tr.by,
			k.Tenant, k.Group, old.Generation, old.Committed, old.Issued))
		if err != nil {
			return err
		}
	}
	if old.Generation != g.Generation {
		return advanceGaps(tx, tr)
	}
	return saveLeases(tx, tr)
}

func resetMembers(tx *gorm.DB, tr *transition, deleted bool) error {
	k := tr.cmd.Key
	err := tx.Exec(`DELETE FROM rule_group_member WHERE tenant_id=? AND group_id=?`, k.Tenant, k.Group).Error
	if err != nil {
		return db.MapError(err)
	}
	if deleted {
		return nil
	}
	return addMembers(tx, tr)
}

// 恢复后的新流只允许在显式重新启用且旧代待办均已终结后采用。原位置保留原代次供隔离核对。
func (s *Store) bindEpoch(tx *gorm.DB, k biz.Key, now time.Time) error {
	return cas(tx.Exec(`UPDATE rule_sub_head SET stream_epoch=?,updated_at=?,updated_by=?,
    stream_created_ns=CASE WHEN stream_epoch=? THEN stream_created_ns ELSE 0 END
    WHERE tenant_id=? AND subscription_id=? AND (stream_epoch=? OR NOT EXISTS (
       SELECT 1 FROM rule_sub_dispatch WHERE tenant_id=? AND subscription_id=? AND completed_at IS NULL
       AND stream_epoch<>?))`,
		s.Epoch, now, system, s.Epoch, k.Tenant, k.Subscription, s.Epoch, k.Tenant, k.Subscription, s.Epoch))
}
