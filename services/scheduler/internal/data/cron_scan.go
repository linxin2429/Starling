package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

const candidatesSQL = `SELECT id, tenant_id, schedule_id, wake_at FROM cron_cursor
	WHERE shard = ? AND wake_at <= ?`

const candidateCursorSQL = ` AND (wake_at, id) > (?, ?)`

const candidateOrder = ` ORDER BY wake_at, id LIMIT ?`

// Candidates 使用 (wake_at, id) 严格翻页，平台连接不读取任何业务载荷。
func (s *DueStore) Candidates(ctx context.Context, shard int, cutoff time.Time, after biz.Cursor, limit int) (
	[]biz.CronCandidate, error,
) {
	var rows []biz.CronCandidate
	err := s.scanInOrder(ctx, func(tx *gorm.DB) error {
		rows = nil
		if after.ID == uuid.Nil {
			return tx.Raw(candidatesSQL+candidateOrder, shard, cutoff, limit).Scan(&rows).Error
		}
		return tx.Raw(candidatesSQL+candidateCursorSQL+candidateOrder,
			shard, cutoff, after.FireAt, after.ID, limit).Scan(&rows).Error
	})
	return rows, err
}

// ExpiredRequests 仅返回过期请求在应用事务中复核所需的定位信息。
func (s *DueStore) ExpiredRequests(ctx context.Context, shard int, until time.Time, limit int) ([]biz.EndedRef, error) {
	var rows []biz.EndedRef
	err := s.scan(ctx, func(tx *gorm.DB) error {
		rows = nil
		return tx.Raw(`SELECT id, tenant_id, expires_at AS ended_at FROM cron_request
		  WHERE shard = ? AND expires_at <= ? ORDER BY expires_at, id LIMIT ?`, shard, until, limit).Scan(&rows).Error
	})
	return rows, err
}

// PurgeRequests 复核过期时间后只删除空闲请求。重用请求号时生成的新行 ID 不在本次范围内。
func (s *Store) PurgeRequests(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, until time.Time) (int64, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return 0, err
	}
	r := tx.Exec(`WITH expired AS (
		 SELECT id FROM cron_request WHERE tenant_id = ? AND id = ANY(?::uuid[]) AND expires_at <= ?
		 ORDER BY id FOR UPDATE SKIP LOCKED
	   ) DELETE FROM cron_request r USING expired e
	   WHERE r.tenant_id = ? AND r.id = e.id AND r.expires_at <= ?`, tenant, db.Array(ids), until, tenant, until)
	return r.RowsAffected, db.MapError(r.Error)
}

// Sample 统计分片的待发和滞后。只认仍挂载在流水父表上的未来完整月分区。
func (s *DueStore) Sample(ctx context.Context, shard int, now time.Time) (biz.CronSample, error) {
	now = now.UTC()
	month := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	next := make([]string, 3)
	for i := range next {
		next[i] = db.PartitionName("cron_occurrence", month.AddDate(0, i+1, 0))
	}
	var sample biz.CronSample
	err := s.scan(ctx, func(tx *gorm.DB) error {
		sample = biz.CronSample{}
		return tx.Raw(`SELECT
		  (SELECT count(id) FROM cron_cursor WHERE shard = ? AND pending_decided_at IS NOT NULL) AS pending,
		  (SELECT min(pending_decided_at) FROM cron_cursor
		    WHERE shard = ? AND pending_decided_at IS NOT NULL) AS oldest,
		  (SELECT min(next_at) FROM cron_cursor WHERE shard = ? AND next_at IS NOT NULL) AS due,
		  (SELECT count(id) FROM cron_schedule WHERE shard = ? AND blocked_at IS NOT NULL) AS blocked,
		  (SELECT count(c.oid) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		     WHERE i.inhparent = 'cron_occurrence'::regclass AND c.relname = ANY(?::text[])
		      AND NOT i.inhdetachpending) AS future_partitions`,
			shard, shard, shard, shard, db.Array(next)).Scan(&sample).Error
	})
	return sample, err
}
