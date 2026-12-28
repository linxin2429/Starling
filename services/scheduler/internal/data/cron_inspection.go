package data

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// Enumerate 沿各表的定位索引按分片分页，不访问定义、请求摘要或响应。流水查询强制给出时间范围。
func (s *DueStore) Enumerate(ctx context.Context, p biz.InspectionPage) ([]biz.InspectionKey, error) {
	if p.Limit < 1 || p.Limit > 500 || !p.From.Before(p.Until) {
		return nil, errors.New("scheduler: 非法巡检范围")
	}
	var rows []biz.InspectionKey
	err := s.scan(ctx, func(tx *gorm.DB) error {
		rows = nil
		var query *gorm.DB
		switch p.Table {
		case biz.CheckSchedules:
			query = tx.Raw(`SELECT id, tenant_id FROM cron_schedule
			  WHERE shard = ? AND id > ? ORDER BY id LIMIT ?`, p.Shard, p.After.ID, p.Limit)
		case biz.CheckCursors:
			query = tx.Raw(`SELECT id, tenant_id, schedule_id FROM cron_cursor
			  WHERE shard = ? AND id > ? ORDER BY id LIMIT ?`, p.Shard, p.After.ID, p.Limit)
		case biz.CheckOccurrences:
			query = tx.Raw(`SELECT id, tenant_id, schedule_id, created_at FROM cron_occurrence
			   WHERE shard = ? AND created_at >= ? AND created_at < ? AND (created_at, id) > (?, ?)
			   ORDER BY created_at, id LIMIT ?`,
				p.Shard, p.From, p.Until, p.After.CreatedAt, p.After.ID, p.Limit)
		case biz.CheckRequests:
			query = tx.Raw(`SELECT id, tenant_id, expires_at AS created_at FROM cron_request
			   WHERE shard = ? AND (expires_at, id) > (?, ?)
			   ORDER BY expires_at, id LIMIT ?`, p.Shard, p.After.CreatedAt, p.After.ID, p.Limit)
		case biz.CheckCapacity:
			query = tx.Raw(`SELECT id, tenant_id FROM cron_capacity WHERE id > ? ORDER BY id LIMIT ?`,
				p.After.ID, p.Limit)
		default:
			return errors.New("scheduler: 未知巡检对象")
		}
		return query.Scan(&rows).Error
	})
	return rows, err
}

const invalidSchedulesSQL = `
SELECT count(s.id)
FROM cron_schedule s
LEFT JOIN cron_cursor c ON c.tenant_id = s.tenant_id AND c.schedule_id = s.id
LEFT JOIN cron_capacity b ON b.tenant_id = s.tenant_id AND b.owner = s.owner
WHERE s.tenant_id = ? AND s.id = ANY(?::uuid[]) AND (
  c.id IS NULL OR
  (s.origin = 'business' AND (s.state <> 'disabled' OR c.pending_id IS NOT NULL) AND b.id IS NULL)
)`

const invalidCursorsSQL = `
SELECT count(c.id)
FROM cron_cursor c LEFT JOIN cron_schedule s ON s.tenant_id = c.tenant_id AND s.id = c.schedule_id
WHERE c.tenant_id = ? AND c.id = ANY(?::uuid[]) AND (
  s.id IS NULL OR s.shard <> c.shard OR (s.state = 'active') <> (c.next_at IS NOT NULL) OR
  c.pending_revision > s.revision OR c.wake_at IS DISTINCT FROM coalesce(c.retry_at, c.next_at)
)`

const invalidCapacitySQL = `
SELECT count(b.id)
FROM cron_capacity b
WHERE b.tenant_id = ? AND b.id = ANY(?::uuid[]) AND b.held <> (
  SELECT count(s.id) FROM cron_schedule s
   LEFT JOIN cron_cursor c ON c.tenant_id = s.tenant_id AND c.schedule_id = s.id
   WHERE s.tenant_id = b.tenant_id AND s.owner = b.owner AND s.origin = 'business'
    AND (s.state <> 'disabled' OR c.pending_id IS NOT NULL)
)`

// Invalid 用一条租户内查询核验一批引用，只报告异常，不级联或删除。
func (s *Store) Invalid(ctx context.Context, tenant uuid.UUID, p biz.InspectionPage,
	keys []biz.InspectionKey,
) (int64, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return 0, err
	}
	ids := make([]uuid.UUID, len(keys))
	for i, key := range keys {
		if key.TenantID != tenant {
			return 0, db.ErrTenantMismatch
		}
		ids[i] = key.ID
		if p.Table == biz.CheckOccurrences {
			ids[i] = key.ScheduleID
		}
	}
	var query *gorm.DB
	switch p.Table {
	case biz.CheckSchedules:
		query = tx.Raw(invalidSchedulesSQL, tenant, db.Array(ids))
	case biz.CheckCursors:
		query = tx.Raw(invalidCursorsSQL, tenant, db.Array(ids))
	case biz.CheckCapacity:
		query = tx.Raw(invalidCapacitySQL, tenant, db.Array(ids))
	case biz.CheckOccurrences:
		// 时间范围和主键已在平台池读取。逻辑引用只需在相应租户反查存在性。
		query = tx.Raw(`SELECT count(k.id) FROM unnest(?::uuid[]) k(id)
		  LEFT JOIN cron_schedule s ON s.tenant_id = ? AND s.id = k.id
		  WHERE s.id IS NULL OR s.shard <> ?`, db.Array(ids), tenant, p.Shard)
	case biz.CheckRequests:
		query = tx.Raw(`SELECT count(id) FROM cron_request WHERE tenant_id = ? AND id = ANY(?::uuid[])
		   AND (response = ''::bytea OR expires_at <= created_at)`, tenant, db.Array(ids))
	default:
		return 0, errors.New("scheduler: 非法巡检对象")
	}
	var n int64
	err = query.Scan(&n).Error
	return n, db.MapError(err)
}

// Progress 只开放给平台租户。仅通过应用连接读取上一次提交的已查边界。
func (s *Store) Progress(ctx context.Context, tenant uuid.UUID, shard int) (biz.InspectionProgress, error) {
	if tenant.String() != audit.PlatformTenantID {
		return biz.InspectionProgress{}, db.ErrTenantMismatch
	}
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return biz.InspectionProgress{}, err
	}
	var progress biz.InspectionProgress
	err = tx.Raw(`SELECT lease_revision AS revision, checked_until, orphan_count AS orphans
		FROM cron_inspection_progress WHERE tenant_id = ? AND shard = ?`, tenant, shard).Scan(&progress).Error
	progress.CheckedUntil = progress.CheckedUntil.UTC()
	return progress, db.MapError(err)
}

// Advance 条件更新租约代次与旧水位。失败或发现孤儿时不前移已核查边界，未完成时保留非零告警。
func (s *Store) Advance(ctx context.Context, tenant uuid.UUID, r biz.InspectionReport) (bool, error) {
	if tenant.String() != audit.PlatformTenantID {
		return false, db.ErrTenantMismatch
	}
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return false, err
	}
	until, orphans := r.Until, r.Orphans
	if r.Incomplete || r.Orphans > 0 {
		until = r.Previous.CheckedUntil
	}
	if r.Incomplete {
		orphans = max(r.Previous.Orphans, orphans)
	}
	id := idgen.NewV7At(r.Until)
	row := tx.Exec(`INSERT INTO cron_inspection_progress AS p
		(id, tenant_id, shard, lease_revision, checked_until, orphan_count,
		 created_at, updated_at, created_by, updated_by)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'system:scheduler', 'system:scheduler')
		ON CONFLICT (tenant_id, shard) DO UPDATE SET
		  lease_revision = EXCLUDED.lease_revision, checked_until = EXCLUDED.checked_until,
		  orphan_count = EXCLUDED.orphan_count, updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by
		WHERE p.lease_revision = ? AND p.lease_revision <= EXCLUDED.lease_revision AND p.checked_until = ?`,
		id, tenant, r.Shard, r.Revision, until, orphans, r.Until, r.Until,
		r.Previous.Revision, r.Previous.CheckedUntil)
	return row.RowsAffected == 1, db.MapError(row.Error)
}
