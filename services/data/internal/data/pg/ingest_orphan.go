package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

type checkPage struct {
	PlanDay, PlatformStartedAt time.Time
	PlatformTable              int
	PlatformCursor             uuid.UUID
}

// Inspect 核对平台进度表。每次最多取 1000 个待核对行，引用和巡检位置在同一主库事务中确认。
// 只把问题计入当日结果，不删除孤儿或补造缺少的位图、冻结凭证。
func (j *Journal) Inspect(ctx context.Context, lease int64) (int64, error) {
	var findings int64
	err := j.leased(db.WithTenant(ctx, audit.PlatformTenantID), lease, func(tx *gorm.DB) error {
		const query = `SELECT plan_day,platform_started_at,platform_table,platform_cursor FROM data_orphan_check
            WHERE tenant_id=? AND platform_day IS NULL AND plan_day<=?
            ORDER BY plan_day LIMIT 1 FOR UPDATE SKIP LOCKED`
		var job checkPage
		due := j.Clock.Now().UTC().Add(-130 * time.Minute).Format(time.DateOnly)
		res := tx.Raw(query, audit.PlatformTenantID, due).Scan(&job)
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		if job.PlatformStartedAt.IsZero() {
			job.PlatformStartedAt = j.Clock.Now().UTC()
		}
		n, err := j.inspectPage(tx, &job)
		if err != nil {
			return err
		}
		findings = n
		const update = `UPDATE data_orphan_check SET platform_table=?,platform_cursor=NULLIF(?::uuid,?::uuid),
            platform_findings=platform_findings+?,platform_started_at=?,
            platform_day=CASE WHEN ?=5 THEN plan_day END,updated_at=clock_timestamp(),updated_by='system:data'
            WHERE tenant_id=? AND plan_day=? AND platform_day IS NULL`
		return one(tx.Exec(update, job.PlatformTable, job.PlatformCursor, uuid.Nil, n, job.PlatformStartedAt,
			job.PlatformTable, audit.PlatformTenantID, job.PlanDay))
	})
	if err != nil {
		return 0, err
	}
	return findings, nil
}

func (j *Journal) inspectPage(tx *gorm.DB, job *checkPage) (int64, error) {
	queries := [...]string{checkHealth, checkProgress, checkBitmap, checkCheckpoint, checkGuard}
	if job.PlatformTable < 0 || job.PlatformTable >= len(queries) {
		return 0, coverage.ErrEvidence
	}
	var rows []struct {
		ID  uuid.UUID
		Bad bool
	}
	const head = `WITH expected AS (SELECT ?::uuid AS epoch,?::integer AS total) `
	const tail = ` WHERE p.id>? AND p.created_at<=? ORDER BY p.id LIMIT 1000`
	query := head + queries[job.PlatformTable] + tail
	check := tx.Raw(query, j.Epoch, j.Partitions, job.PlatformCursor, job.PlatformStartedAt)
	if err := check.Scan(&rows).Error; err != nil {
		return 0, err
	}
	var count int64
	for _, row := range rows {
		if row.Bad {
			count++
		}
		job.PlatformCursor = row.ID
	}
	if len(rows) < 1000 {
		job.PlatformTable++
		job.PlatformCursor = uuid.Nil
	}
	return count, nil
}

const (
	checkHealth = `SELECT p.id,(p.source_epoch<>e.epoch OR p.partition_count<>e.total
        OR p.source_partition>=e.total OR u.id IS NULL OR t.id IS NULL OR g.id IS NULL
        OR p.contiguous_seq>t.contiguous_seq OR p.tail_seq>t.tail_seq) AS bad
        FROM ingest_health p CROSS JOIN expected e
        LEFT JOIN ingest_progress u ON u.source_epoch=p.source_epoch AND u.stream='UPLINK_'||p.source_partition
        LEFT JOIN ingest_progress t ON t.source_epoch=p.source_epoch AND t.stream='EVENTS_'||p.source_partition
        LEFT JOIN ingest_plan_gc g ON g.source_epoch=p.source_epoch AND g.source_partition=p.source_partition`

	checkProgress = `SELECT p.id,(p.source_epoch<>e.epoch OR cardinality(p.max_event_seq)<>e.total
        OR (p.stream<>'SCRIPT_RETRY' AND NOT EXISTS (SELECT 1 FROM ingest_health h
            WHERE h.source_epoch=p.source_epoch AND
            p.stream IN ('UPLINK_'||h.source_partition,'EVENTS_'||h.source_partition,
                'TELEMETRY_RAW_'||h.source_partition,'TELEMETRY_'||h.source_partition)))) AS bad
        FROM ingest_progress p CROSS JOIN expected e`

	checkBitmap = `SELECT p.id,(r.id IS NULL OR r.source_epoch<>e.epoch
        OR p.block_no<r.contiguous_seq/8192 OR octet_length(p.bits)<>1024) AS bad
        FROM ingest_bitmap p CROSS JOIN expected e
        LEFT JOIN ingest_progress r ON r.id=p.progress_id`

	checkCheckpoint = `SELECT p.id,(p.source_epoch<>e.epoch OR cardinality(p.uplink) NOT IN (e.total,2*e.total)
        OR (p.state IN ('retry','events','ready') AND (p.retry_seq IS NULL OR p.max_retry_seq IS NULL))
        OR (p.state IN ('events','ready') AND (p.events IS NULL OR p.max_event_seq IS NULL))
        OR (p.state='ready' AND p.settled_at IS NULL)) AS bad
        FROM ingest_checkpoint p CROSS JOIN expected e`

	checkGuard = `SELECT p.id,p.bad FROM (
        SELECT p.id,p.created_at,(p.source_epoch<>e.epoch OR p.source_partition>=e.total OR p.plan_created_at IS NULL
        OR (p.intent IS NOT NULL AND (p.checkpoint_id IS NULL OR p.intent>p.target_seq))
        OR (p.checkpoint_id IS NOT NULL AND (c.id IS NULL OR c.state NOT IN ('events','ready')
          OR c.uplink[p.source_partition+1] IS DISTINCT FROM p.uplink_seq OR p.uplink_seq<>p.target_seq
          OR p.retry_seq IS DISTINCT FROM c.retry_seq))) AS bad
        FROM ingest_plan_gc p CROSS JOIN expected e LEFT JOIN ingest_checkpoint c
        ON c.source_epoch=p.source_epoch AND c.id=p.checkpoint_id
        UNION ALL
        SELECT f.id,f.created_at,(f.source_epoch<>e.epoch OR f.source_partition>=e.total
            OR g.id IS NULL OR u.id IS NULL OR t.id IS NULL OR f.source_seq<=u.base_seq
            OR f.target_seq<=t.base_seq) AS bad
        FROM data_dlq_replay_fence f CROSS JOIN expected e
        LEFT JOIN ingest_plan_gc g ON g.source_epoch=f.source_epoch AND g.source_partition=f.source_partition
        LEFT JOIN ingest_progress u ON u.source_epoch=f.source_epoch AND u.stream='UPLINK_'||f.source_partition
        LEFT JOIN ingest_progress t ON t.source_epoch=f.source_epoch AND t.stream=f.stream
        WHERE f.tenant_id=current_setting('app.tenant_id')::uuid) p`
)
