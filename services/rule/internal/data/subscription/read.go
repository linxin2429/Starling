package subscription

import (
	"context"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Get 在同一可重复读快照下返回配置及本操作所需的有限窗口。
func (s *Store) Get(ctx context.Context, q biz.Query) (*biz.Snapshot, error) {
	var st *biz.Snapshot
	err := s.tx(ctx, q.Key.Tenant, false, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		st, err = s.load(ctx, tx, q, false)
		return err
	})
	if err != nil {
		return nil, err
	}
	return st, nil
}

func (s *Store) load(ctx context.Context, tx *gorm.DB, q biz.Query, write bool) (*biz.Snapshot, error) {
	st := &biz.Snapshot{Leases: map[int64]biz.Lease{}, Entries: map[int64]biz.Entry{}}
	if q.Method == "create_subscription" {
		if !write {
			return nil, biz.ErrInvalid
		}
		return st, s.Catalog.Ensure(ctx, q.Key.Tenant)
	}
	now := s.now()
	if q.Method == "stats" {
		st.AsOf = now
	}
	if err := loadSubscription(tx, q.Key, st, now, write); err != nil {
		return nil, err
	}
	switch q.Method {
	case "delete_subscription", "create_group":
		return st, s.references(ctx, tx, q, st)
	case "preview_retention", "update_subscription":
		return st, loadImpact(tx, q, st, now)
	}
	if q.Key.Group == "" {
		return st, nil
	}
	return st, s.loadGroup(tx, q, st, write)
}

func (s *Store) references(ctx context.Context, tx *gorm.DB, q biz.Query, st *biz.Snapshot) error {
	k := q.Key
	err := tx.Raw(`SELECT count(1) FROM rule_subscription_group WHERE tenant_id=? AND subscription_id=?
        AND deleted_at IS NULL`, k.Tenant, k.Subscription).Scan(&st.Count).Error
	if err != nil {
		return db.MapError(err)
	}
	if q.Method != "delete_subscription" {
		return nil
	}
	st.References, err = s.Catalog.References(ctx, k.Tenant, "SUBSCRIPTION", k.Subscription, 0)
	if err != nil || st.References != 0 {
		return err
	}
	// 规则解除绑定后仍可能有已承诺但尚未形成正式位置的待办。
	return db.MapError(tx.Raw(`SELECT count(1) FROM rule_sub_dispatch
     WHERE tenant_id=? AND subscription_id=? AND completed_at IS NULL`,
		k.Tenant, k.Subscription).Scan(&st.References).Error)
}

type subscriptionRow struct {
	ID, DisplayName, CreatedBy            string
	Sources, Fields, OwnerAuth            string
	SchemaRevision, RetentionUs, Revision int64
	MaxMessages                           int32
	Enabled                               bool
	CreatedAt, UpdatedAt                  time.Time
}

const subColumns = `id,display_name,created_by,sources::text,fields::text,owner_auth::text,schema_revision,
    retention_us,revision,max_messages,enabled,created_at,updated_at`

func (r *subscriptionRow) build() (biz.Subscription, error) {
	sub := biz.Subscription{
		ID: r.ID, DisplayName: r.DisplayName, Creator: strings.TrimPrefix(r.CreatedBy, "user:"),
		Schema: r.SchemaRevision, Revision: r.Revision, Enabled: r.Enabled,
		Retention: biz.Retention{Duration: time.Duration(r.RetentionUs) * time.Microsecond, Count: r.MaxMessages},
		Created:   r.CreatedAt.UTC(), Updated: r.UpdatedAt.UTC(),
	}
	if err := decode(r.Sources, &sub.Sources); err != nil {
		return biz.Subscription{}, err
	}
	if err := decode(r.Fields, &sub.Fields); err != nil {
		return biz.Subscription{}, err
	}
	if err := decode(r.OwnerAuth, &sub.Owner); err != nil {
		return biz.Subscription{}, err
	}
	return sub, nil
}

func loadSubscription(tx *gorm.DB, k biz.Key, st *biz.Snapshot, now time.Time, write bool) error {
	var h struct {
		Tail, RetentionFloor int64
		LastIndexedAt        time.Time
	}
	err := one(tx.Raw(`SELECT tail,retention_floor,last_indexed_at FROM rule_sub_head
        WHERE tenant_id=? AND subscription_id=?`+lock(write), k.Tenant, k.Subscription).Scan(&h))
	if err != nil {
		return err
	}
	var r subscriptionRow
	err = one(tx.Raw(`SELECT `+subColumns+` FROM rule_subscription WHERE tenant_id=? AND id=?
        AND deleted_at IS NULL`+lock(write), k.Tenant, k.Subscription).Scan(&r))
	if err != nil {
		return err
	}
	if st.Sub, err = r.build(); err != nil {
		return err
	}
	st.Head = biz.Head{Tail: h.Tail, Floor: h.RetentionFloor, LastIndex: h.LastIndexedAt.UTC()}
	return earliest(tx, k, &st.Head, now)
}

func earliest(tx *gorm.DB, k biz.Key, h *biz.Head, now time.Time) error {
	// 未对齐索引也保留位置，不得因创建消费组而跳过。
	err := tx.Raw(`SELECT COALESCE((SELECT position FROM rule_sub_entry
        WHERE tenant_id=? AND subscription_id=? AND position>=? AND expire_at>? AND state<>'MISSING'
        ORDER BY position LIMIT 1),?::bigint)`,
		k.Tenant, k.Subscription, h.Floor, now, h.Tail+1).Scan(&h.Earliest).Error
	h.Truncated = h.Earliest > 1
	return db.MapError(err)
}

type groupRow struct {
	ID, DisplayName, CreatedBy, StartMode, Apps      string
	LeaseUs, Revision, GroupRevision, Poison         int64
	Generation, Anchor, Committed, Issued, ReadFloor int64
	MaxInflight                                      int32
	Paused                                           bool
	CreatedAt, UpdatedAt                             time.Time
}

func (r *groupRow) build() (biz.Group, error) {
	g := biz.Group{
		ID: r.ID, DisplayName: r.DisplayName, Creator: strings.TrimPrefix(r.CreatedBy, "user:"),
		Start: r.StartMode, Lease: time.Duration(r.LeaseUs) * time.Microsecond, Window: r.MaxInflight,
		Revision: r.Revision, ACL: r.GroupRevision, Paused: r.Paused, Poison: r.Poison,
		Generation: r.Generation, Anchor: r.Anchor, Committed: r.Committed, Issued: r.Issued, ReadFloor: r.ReadFloor,
		Created: r.CreatedAt.UTC(), Updated: r.UpdatedAt.UTC(),
	}
	if err := decode(r.Apps, &g.Apps); err != nil {
		return biz.Group{}, err
	}
	return g, nil
}

func loadCursor(tx *gorm.DB, k biz.Key, st *biz.Snapshot, write bool) error {
	var row groupRow
	err := one(tx.Raw(`SELECT id,display_name,created_by,start_mode,lease_us,revision,group_revision,poison,
        max_inflight,paused,created_at,updated_at FROM rule_subscription_group
        WHERE tenant_id=? AND subscription_id=? AND id=? AND deleted_at IS NULL`+lock(write),
		k.Tenant, k.Subscription, k.Group).Scan(&row))
	if err != nil {
		return err
	}
	var cursor struct{ Generation, Anchor, Committed, Issued, ReadFloor int64 }
	err = one(tx.Raw(`SELECT generation,anchor,committed,issued,read_floor FROM rule_group_cursor
        WHERE tenant_id=? AND group_id=?`+lock(write), k.Tenant, k.Group).Scan(&cursor))
	if err != nil {
		return err
	}
	row.Generation, row.Anchor, row.Committed = cursor.Generation, cursor.Anchor, cursor.Committed
	row.Issued, row.ReadFloor = cursor.Issued, cursor.ReadFloor
	err = tx.Raw(`SELECT COALESCE(jsonb_agg(app_id ORDER BY app_id),'[]'::jsonb)::text
        FROM rule_group_member WHERE tenant_id=? AND group_id=?`, k.Tenant, k.Group).Scan(&row.Apps).Error
	if err != nil {
		return db.MapError(err)
	}
	st.Group, err = row.build()
	return err
}

func (s *Store) loadGroup(tx *gorm.DB, q biz.Query, st *biz.Snapshot, write bool) error {
	if err := loadCursor(tx, q.Key, st, write); err != nil {
		return err
	}
	if err := loadGaps(tx, q, st); err != nil {
		return err
	}
	switch q.Method {
	case "seek", "preview_seek":
		if q.Target > 0 && q.Target <= st.Head.Tail {
			// 已确认的历史位置可能在该组没有缺口记录，回退仍须核实其实际可读边界。
			var readable bool
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM rule_sub_entry
         WHERE tenant_id=? AND subscription_id=? AND position=? AND expire_at>? AND state='AVAILABLE')`,
				q.Key.Tenant, q.Key.Subscription, q.Target, s.now()).Scan(&readable).Error; err != nil {
				return db.MapError(err)
			}
			if !readable {
				return biz.ErrInvalid
			}
		}
	case "open":
		return loadTicket(tx, q, st, write)
	case "issue_ticket", "renew", "get", "pause":
		return nil
	case "pull", "nack", "extend", "ack", "stats", "update_group":
		if err := loadEntries(tx, q.Key, st, write); err != nil {
			return err
		}
	}
	if err := loadLeases(tx, q, st, write); err != nil {
		return err
	}
	if q.Method == "stats" {
		return loadStats(tx, q.Key, st)
	}
	return nil
}
