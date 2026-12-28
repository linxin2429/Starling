package subscription

import (
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

type gapRow struct {
	ID, Cause                                                                         string
	Generation, FromPosition, ThroughPosition, EarliestAvailable, LastCommitted, Tail int64
	CreatedAt, ResolvedAt                                                             time.Time
}

func (r *gapRow) build() biz.Gap {
	return biz.Gap{
		ID: r.ID, Cause: biz.GapCause(r.Cause), Generation: r.Generation,
		Span:     biz.Span{From: r.FromPosition, Through: r.ThroughPosition},
		Earliest: r.EarliestAvailable, Committed: r.LastCommitted, Tail: r.Tail,
		Created: r.CreatedAt.UTC(), Resolved: r.ResolvedAt.UTC(),
	}
}

const gapColumns = `id,cause,generation,from_position,through_position,earliest_available,last_committed,
    tail,created_at,resolved_at`

func loadGaps(tx *gorm.DB, q biz.Query, st *biz.Snapshot) error {
	k, g := q.Key, st.Group
	query := `SELECT ` + gapColumns + ` FROM rule_sub_gap
        WHERE tenant_id=? AND group_id=? AND generation=? AND resolved_at IS NULL`
	args := []any{k.Tenant, k.Group, g.Generation}
	switch q.Method {
	case "seek", "preview_seek", "delete_group":
		// 处置时须保留本代未跳过的全部缺口。
	case "missing":
		query += " AND through_position>=? AND from_position<=?"
		args = append(args, q.Positions[0]-1, q.Positions[len(q.Positions)-1]+1)
	default:
		query += " AND through_position>? AND from_position<=?"
		args = append(args, g.Committed, g.Committed+int64(g.Window))
	}
	var rows []gapRow
	if err := tx.Raw(query+" ORDER BY from_position", args...).Scan(&rows).Error; err != nil {
		return db.MapError(err)
	}
	for i := range rows {
		st.Gaps = append(st.Gaps, rows[i].build())
	}
	return nil
}

type entryRow struct {
	OwnerAuth, SourceAuth                           string
	SubscriptionRevision                            int64
	Position, StreamSeq, StreamCreatedNs            int64
	StreamEpoch, ActionID, DispatchID, State, Cause string
	WireDigest                                      []byte
	CreatedAt, PublishedAt, ExpireAt                time.Time
}

const entryColumns = `position,stream_seq,stream_created_ns,stream_epoch,action_id,dispatch_id,state,cause,
    wire_digest,created_at,published_at,expire_at,owner_auth::text,source_auth::text,subscription_revision`

func (r *entryRow) build() (biz.Entry, error) {
	hash, err := digest(r.WireDigest)
	if err != nil {
		return biz.Entry{}, err
	}
	var owner biz.Actor
	if err := decode(r.OwnerAuth, &owner); err != nil {
		return biz.Entry{}, err
	}
	return biz.Entry{
		Owner: owner, SourceAuth: r.SourceAuth, Revision: r.SubscriptionRevision,
		Position: r.Position, Sequence: r.StreamSeq, CreatedNS: r.StreamCreatedNs,
		StreamEpoch: r.StreamEpoch, Action: r.ActionID, Dispatch: r.DispatchID, Wire: hash,
		Created: r.CreatedAt.UTC(), Published: r.PublishedAt.UTC(), Expires: r.ExpireAt.UTC(),
		Ready: r.State == "AVAILABLE", Missing: biz.GapCause(r.Cause),
	}, nil
}

func loadEntries(tx *gorm.DB, k biz.Key, st *biz.Snapshot, write bool) error {
	first := st.Group.Committed
	var rows []entryRow
	err := tx.Raw(`SELECT `+entryColumns+` FROM rule_sub_entry WHERE tenant_id=? AND subscription_id=?
        AND position>? AND position<=? ORDER BY position`+lock(write),
		k.Tenant, k.Subscription, first, first+int64(st.Group.Window)).Scan(&rows).Error
	if err != nil {
		return db.MapError(err)
	}
	for i := range rows {
		entry, err := rows[i].build()
		if err != nil {
			return err
		}
		st.Entries[entry.Position] = entry
	}
	return nil
}

type leaseRow struct {
	Position, Attempt, GroupRevision                   int64
	Recipient                                          string
	DeliveryCount, Failures                            int32
	TokenHash                                          []byte
	FirstAt, LeaseUntil, VisibleAt, AckedAt, StubUntil time.Time
}

func (r *leaseRow) build() (biz.Lease, error) {
	lease := biz.Lease{
		Position: r.Position, Attempt: r.Attempt, ACL: r.GroupRevision,
		Count: r.DeliveryCount, Failures: r.Failures, First: r.FirstAt.UTC(), Until: r.LeaseUntil.UTC(),
		Visible: r.VisibleAt.UTC(), Acked: r.AckedAt.UTC(), StubUntil: r.StubUntil.UTC(),
	}
	if err := decode(r.Recipient, &lease.Recipient); err != nil {
		return biz.Lease{}, err
	}
	if r.TokenHash != nil {
		h, err := digest(r.TokenHash)
		if err != nil {
			return biz.Lease{}, err
		}
		lease.Token = h
	}
	return lease, nil
}

func loadLeases(tx *gorm.DB, q biz.Query, st *biz.Snapshot, write bool) error {
	k, g := q.Key, st.Group
	sql := `SELECT position,attempt,group_revision,recipient::text,delivery_count,failures,token_hash,
        first_at,lease_until,visible_at,acked_at,stub_until FROM rule_sub_lease
        WHERE tenant_id=? AND group_id=? AND generation=? AND ((position>? AND position<=?)`
	args := []any{k.Tenant, k.Group, g.Generation, g.Committed, g.Issued}
	if q.Method == "ack" && len(q.Positions) > 0 {
		sql += " OR position IN ?"
		args = append(args, q.Positions)
	}
	var rows []leaseRow
	if err := tx.Raw(sql+") ORDER BY position"+lock(write), args...).Scan(&rows).Error; err != nil {
		return db.MapError(err)
	}
	for i := range rows {
		lease, err := rows[i].build()
		if err != nil {
			return err
		}
		st.Leases[lease.Position] = lease
	}
	return nil
}

func loadTicket(tx *gorm.DB, q biz.Query, st *biz.Snapshot, write bool) error {
	var r struct {
		ID, Recipient                       string
		SourceHash                          []byte
		Revision, GroupRevision, Generation int64
		ExpireAt                            time.Time
	}
	k := q.Key
	err := one(tx.Raw(`SELECT id,recipient::text,source_hash,revision,group_revision,generation,expire_at
        FROM rule_sub_ticket WHERE tenant_id=? AND subscription_id=? AND group_id=?
        AND token_hash=? AND consumed_at IS NULL`+lock(write),
		k.Tenant, k.Subscription, k.Group, q.Ticket[:]).Scan(&r))
	if err != nil {
		return err
	}
	source, err := digest(r.SourceHash)
	if err != nil {
		return err
	}
	st.Ticket = biz.Ticket{
		Key: k, ID: r.ID, Token: q.Ticket, Source: source,
		Revision: r.Revision, ACL: r.GroupRevision, Generation: r.Generation, Expires: r.ExpireAt.UTC(),
	}
	return decode(r.Recipient, &st.Ticket.Actor)
}

func loadStats(tx *gorm.DB, k biz.Key, st *biz.Snapshot) error {
	g := st.Group
	err := tx.Raw(`SELECT COALESCE(sum(through_position-from_position+1),0) FROM rule_sub_gap
        WHERE tenant_id=? AND group_id=? AND generation=? AND resolved_at IS NULL`,
		k.Tenant, k.Group, g.Generation).Scan(&st.Stats.Missing).Error
	if err != nil {
		return db.MapError(err)
	}
	// 窗口外没有稀疏确认，仍须去除已登记缺口与已淘汰索引的交集。
	var outside int64
	err = tx.Raw(`SELECT count(1) FROM rule_sub_entry e WHERE e.tenant_id=? AND e.subscription_id=?
	  AND e.position>? AND (e.state='MISSING' OR e.position<? OR e.expire_at<=?)
	  AND NOT EXISTS (SELECT 1 FROM rule_sub_gap g WHERE g.tenant_id=e.tenant_id AND g.group_id=?
	  AND g.generation=? AND g.resolved_at IS NULL AND e.position BETWEEN g.from_position AND g.through_position)`,
		k.Tenant, k.Subscription, g.Committed+int64(g.Window), st.Head.Floor, st.AsOf,
		k.Group, g.Generation).Scan(&outside).Error
	if err != nil {
		return db.MapError(err)
	}
	st.Stats.Missing += outside
	err = tx.Raw(`SELECT count(1) FROM rule_sub_entry WHERE tenant_id=? AND subscription_id=?
        AND position>? AND position>=? AND expire_at>? AND state='INDEXING'`,
		k.Tenant, k.Subscription, g.Committed, st.Head.Floor, st.AsOf).Scan(&st.Stats.Indexing).Error
	if err != nil {
		return db.MapError(err)
	}
	if e, ok := st.Entries[g.Committed+1]; ok {
		st.Stats.Oldest = e.Created
	}
	return nil
}
