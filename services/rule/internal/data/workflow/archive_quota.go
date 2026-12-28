package workflow

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// 每个位置是恰好一秒的固定系统租约。两类核对各保留一半，另一类一秒无请求才可借用。
// 对多个副本只持有一把极短的事务锁。未抢到位置不调用 data，也不消耗查证次数。
func (s *Store) reserveCheck(ctx context.Context, first bool) (bool, error) {
	tenant := audit.PlatformTenantID
	lane, other := "ARCHIVE_RPC_FIRST", "ARCHIVE_RPC_RECHECK"
	if !first {
		lane, other = other, lane
	}
	var granted bool
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		now := s.now()
		err := one(tx.Exec(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,reserved_at,created_at,updated_at)
            VALUES (?,?,'ARCHIVE_RPC_LOCK',0,?,?,?) ON CONFLICT (tenant_id,quota_type)
            DO UPDATE SET updated_at=GREATEST(rule_quota.updated_at,excluded.updated_at)`,
			s.id(), tenant, now, now, now))
		if err != nil {
			return err
		}
		err = one(tx.Exec(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,reserved_at,created_at,updated_at)
            VALUES (?,?,?,0,?,?,?) ON CONFLICT (tenant_id,quota_type)
            DO UPDATE SET reserved_at=GREATEST(rule_quota.reserved_at,excluded.reserved_at),
                updated_at=GREATEST(rule_quota.updated_at,excluded.updated_at)`, s.id(), tenant, lane, now, now, now))
		if err != nil {
			return err
		}
		n := s.ArchiveRPCPerSecond
		own := n / 2
		if n%2 != 0 && now.Unix()%2 == 0 {
			own++
		}
		from, to := 0, own
		if !first {
			from, to = own, n
		}
		q := tx.Exec(slotLeaseSQL, tenant, now, from, to, n, other, s.id())
		granted = q.RowsAffected == 1
		return q.Error
	})
	return granted, err
}

const slotLeaseSQL = `WITH q AS (SELECT ?::uuid AS tenant_id,?::timestamptz AS at),
    slots AS (SELECT q.tenant_id, q.at, 'ARCHIVE_RPC_SLOT_'||s.i AS quota_type,
        (s.i>=? AND s.i<?) AS preferred FROM q,generate_series(0,?::integer-1) AS s(i)),
    free AS (SELECT s.tenant_id, s.at, s.quota_type FROM slots s
        LEFT JOIN rule_quota b ON b.tenant_id=s.tenant_id AND b.quota_type=s.quota_type
        WHERE (b.reserved_at IS NULL OR b.reserved_at<=s.at-INTERVAL '1 second')
          AND (s.preferred OR NOT EXISTS(SELECT 1 FROM rule_quota c
              WHERE c.tenant_id=s.tenant_id AND c.quota_type=? AND c.reserved_at>s.at-INTERVAL '1 second'))
        ORDER BY s.preferred DESC, s.quota_type LIMIT 1)
    INSERT INTO rule_quota(id,tenant_id,quota_type,used,reserved_at,created_at,updated_at)
    SELECT ?,tenant_id,quota_type,1,at,at,at FROM free
    ON CONFLICT (tenant_id,quota_type) DO UPDATE SET
        reserved_at=excluded.reserved_at,updated_at=excluded.updated_at
        WHERE rule_quota.reserved_at<=excluded.reserved_at-INTERVAL '1 second'`

func (s *Store) releaseChecks(ctx context.Context, rows []wf.ArchiveRecord) error {
	tenant := rows[0].TenantID
	ids := make([]uuid.UUID, len(rows))
	leases := make([]int64, len(rows))
	for i := range rows {
		id, err := idgen.Parse(rows[i].ID)
		if err != nil {
			return err
		}
		ids[i], leases[i] = id, rows[i].Lease
	}
	return s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Exec(`UPDATE rule_archive_pending p SET lease_until=NULL,updated_at=?
            FROM unnest(?::uuid[],?::bigint[]) AS c(id,lease)
            WHERE p.tenant_id=? AND p.id=c.id AND p.lease=c.lease AND p.lease_until IS NOT NULL`,
			s.now(), db.Array(ids), db.Array(leases), tenant).Error
	})
}
