package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// DecisionTime 必须在登记事务锁齐现有定时器之后执行，不使用事务开始时间。
func (s *Store) DecisionTime(ctx context.Context, tenant uuid.UUID) (time.Time, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return time.Time{}, err
	}
	var t time.Time
	err = tx.Raw("SELECT clock_timestamp()").Row().Scan(&t)
	return t.UTC(), db.MapError(err)
}

const claimIntentsSQL = `
INSERT INTO timer_receipt (id, tenant_id, owner, intent_id, shard, digest, outcome, current_version,
                           expires_at, created_at, updated_at, created_by, updated_by)
SELECT id, ?, ?, intent_id, shard, digest, 'reserved', 0, expires_at, ?, ?, ?, ?
FROM unnest(?::uuid[], ?::uuid[], ?::bigint[], ?::bytea[], ?::timestamptz[])
    AS x(id, intent_id, shard, digest, expires_at)
ORDER BY intent_id ON CONFLICT (tenant_id, owner, intent_id) DO NOTHING`

const readReceiptsSQL = `SELECT intent_id, digest, outcome, current_version, fire_id FROM timer_receipt
    WHERE tenant_id = ? AND owner = ? AND intent_id = ANY(?::uuid[]) AND outcome <> 'reserved'`

// ClaimIntents 在定时器锁之前按唯一键顺序占位。等待并发插入后另起语句，
// 用新快照读取已提交的回执。并发清理掉的旧回执由整组重试重新核对受理时限。
func (s *Store) ClaimIntents(ctx context.Context, tenant uuid.UUID, owner string, claims []biz.IntentClaim,
	now time.Time,
) (map[uuid.UUID]biz.Receipt, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return nil, err
	}
	n := len(claims)
	ids, intents := make([]uuid.UUID, n), make([]uuid.UUID, n)
	shards, digests, expiry := make([]int, n), make([][]byte, n), make([]time.Time, n)
	for i := range claims {
		c := &claims[i]
		ids[i], intents[i] = idgen.NewV7At(now), c.IntentID
		shards[i], digests[i], expiry[i] = c.Shard, c.Digest[:], c.ExpiresAt
	}
	actor := "system:" + owner
	r := tx.Exec(claimIntentsSQL, tenant, owner, now, now, actor, actor,
		db.Array(ids), db.Array(intents), db.Array(shards), db.Array(digests), db.Array(expiry))
	if r.Error != nil {
		return nil, db.MapError(r.Error)
	}
	known := make(map[uuid.UUID]biz.Receipt, n)
	if r.RowsAffected == int64(n) {
		return known, nil
	}
	var rows []biz.Receipt
	err = tx.Raw(readReceiptsSQL, tenant, owner, db.Array(intents)).Scan(&rows).Error
	if err != nil {
		return nil, db.MapError(err)
	}
	if int64(len(rows))+r.RowsAffected != int64(n) {
		return nil, biz.ErrConcurrentCreate
	}
	for _, row := range rows {
		known[row.IntentID] = row
	}
	return known, nil
}

const finishIntentsSQL = `
UPDATE timer_receipt r SET outcome = x.outcome, current_version = x.version, fire_id = x.fire_id,
       expires_at = GREATEST(r.expires_at, ?), updated_at = ?, updated_by = ?
FROM unnest(?::uuid[], ?::text[], ?::bigint[], ?::uuid[]) AS x(intent_id, outcome, version, fire_id)
WHERE r.tenant_id = ? AND r.owner = ? AND r.intent_id = x.intent_id AND r.outcome = 'reserved'`

// FinishIntents 回写首次裁决。配额拒绝没有生效，释放占位以便原意图重新申请。
func (s *Store) FinishIntents(ctx context.Context, tenant uuid.UUID, owner string, results []biz.Receipt,
	now, retainUntil time.Time,
) error {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return err
	}
	var ids, refused []uuid.UUID
	var outcomes []string
	var versions []int64
	var fires []*uuid.UUID
	for i := range results {
		r := &results[i]
		if r.Outcome == biz.QuotaExceeded {
			refused = append(refused, r.IntentID)
			continue
		}
		ids = append(ids, r.IntentID)
		outcomes = append(outcomes, string(r.Outcome))
		versions = append(versions, r.CurrentVersion)
		if r.FireID == uuid.Nil {
			fires = append(fires, nil)
		} else {
			fires = append(fires, &r.FireID)
		}
	}
	if len(refused) > 0 {
		r := tx.Exec(`DELETE FROM timer_receipt WHERE tenant_id = ? AND owner = ?
		      AND intent_id = ANY(?::uuid[]) AND outcome = 'reserved'`, tenant, owner, db.Array(refused))
		if err := affected(r, int64(len(refused))); err != nil {
			return err
		}
	}
	if len(ids) == 0 {
		return nil
	}
	return affected(tx.Exec(finishIntentsSQL, retainUntil, now, "system:"+owner, db.Array(ids),
		db.Array(outcomes), db.Array(versions), db.Array(fires), tenant, owner), int64(len(ids)))
}

const expiredReceiptsSQL = `SELECT id, tenant_id FROM timer_receipt
 WHERE shard = ? AND expires_at <= statement_timestamp() ORDER BY expires_at, id LIMIT ?`

// ListExpiredReceipts 使用主库语句时刻，避免平台时钟超前导致过早回收。
func (s *DueStore) ListExpiredReceipts(ctx context.Context, shard, limit int) ([]biz.EndedRef, error) {
	var rows []biz.EndedRef
	err := s.scanInOrder(ctx, func(tx *gorm.DB) error {
		rows = nil
		return tx.Raw(expiredReceiptsSQL, shard, limit).Scan(&rows).Error
	})
	return rows, err
}

// 锁定行最多一页。将其 ID 交给主键索引，避免外层按租户扫描全部回执再做 Hash Join。
const deleteReceiptsSQL = `WITH expired AS (
   SELECT id FROM timer_receipt
   WHERE tenant_id = ? AND id = ANY(?::uuid[]) AND expires_at <= statement_timestamp()
   ORDER BY id FOR UPDATE SKIP LOCKED
) DELETE FROM timer_receipt r WHERE r.tenant_id = ? AND r.id = ANY(ARRAY(SELECT id FROM expired))`

// DeleteReceipts 在租户事务中按行 ID 升序加锁，再次核对清理截止。
func (s *Store) DeleteReceipts(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (int64, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return 0, err
	}
	r := tx.Exec(deleteReceiptsSQL, tenant, db.Array(ids), tenant)
	return r.RowsAffected, db.MapError(r.Error)
}
