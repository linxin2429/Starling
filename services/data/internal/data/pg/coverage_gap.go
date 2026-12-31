package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// RecordGap 将来源取并集、影响范围取外包。已核实的同一事故重投不能重复分配修复号。
func (e Evidence) RecordGap(ctx context.Context, g coverage.Incident) error {
	if !g.Valid() {
		return coverage.ErrEvidence
	}
	return e.withTenant(ctx, g.TenantID, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if err := lockSources(tx, g.TenantID, g.Sources, &h); err != nil {
			return err
		}
		res := tx.Exec(openGap, idgen.New(), g.TenantID, g.IncidentID, g.Sources, g.ProductID, uuid.Nil, g.Path,
			g.Start, g.End, g.Cause, g.Stream, g.Sequence, h.SourceEpoch, g.DeviceID, uuid.Nil)
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		return advanceRevision(tx, g.TenantID, g.Sources)
	})
}

func lockSources(tx *gorm.DB, tenant uuid.UUID, sources int, h *health) error {
	for bit, src := range []string{coverage.Raw, coverage.Mirror, coverage.Status} {
		if sources&(1<<bit) == 0 {
			continue
		}
		if err := ensureTenant(tx, tenant, src, h); err != nil {
			return err
		}
		var id struct{ ID uuid.UUID }
		if err := one(tx.Raw(`SELECT id FROM data_coverage WHERE tenant_id=? AND source=? AND source_epoch=?
 AND product_id IS NULL AND property_path IS NULL FOR UPDATE`, tenant, src, h.SourceEpoch).Scan(&id)); err != nil {
			return err
		}
	}
	return nil
}

func advanceRevision(tx *gorm.DB, tenant uuid.UUID, sources int) error {
	const update = `UPDATE data_coverage SET revision=revision+1,updated_at=now()
 WHERE tenant_id=? AND product_id IS NULL AND property_path IS NULL
 AND (CASE source WHEN 'raw' THEN 1 WHEN 'mirror' THEN 2 ELSE 4 END & ?)<>0`
	return tx.Exec(update, tenant, sources).Error
}

const openGap = `INSERT INTO coverage_gap AS g(id,tenant_id,incident_id,sources,product_id,property_path,
 range_start,range_end,cause,state,watermarks,device_id)
 VALUES (?,?,?,?,NULLIF(?::uuid,?::uuid),NULLIF(?,''),?,?,?,'open',
 jsonb_build_object('stream',?::text,'sequence',?::bigint,'epoch',?::uuid),NULLIF(?::uuid,?::uuid))
 ON CONFLICT (tenant_id,incident_id) DO UPDATE SET sources=g.sources|EXCLUDED.sources,
 product_id=CASE WHEN g.product_id=EXCLUDED.product_id THEN g.product_id END,
 device_id=CASE WHEN g.product_id=EXCLUDED.product_id AND g.device_id=EXCLUDED.device_id THEN g.device_id END,
 property_path=CASE WHEN g.product_id=EXCLUDED.product_id AND g.property_path=EXCLUDED.property_path
    THEN g.property_path END,
 range_start=LEAST(g.range_start,EXCLUDED.range_start),range_end=GREATEST(g.range_end,EXCLUDED.range_end),
 cause=CASE WHEN g.cause='write' THEN EXCLUDED.cause ELSE g.cause END,updated_at=now()
 WHERE g.state='open' AND g.repair_seq IS NULL AND
 (g.sources|EXCLUDED.sources<>g.sources OR g.range_start>EXCLUDED.range_start OR g.range_end<EXCLUDED.range_end
 OR g.product_id IS DISTINCT FROM EXCLUDED.product_id OR g.property_path IS DISTINCT FROM EXCLUDED.property_path
 OR g.device_id IS DISTINCT FROM EXCLUDED.device_id OR g.cause<>EXCLUDED.cause)`

// Recover 仅在同代检查点涵盖实际补写位置且仍有连续前缀时结案。永久缺位必须先核账，不可自动关闭。
func (e Evidence) Recover(ctx context.Context, tenant uuid.UUID) error {
	return e.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if err := h.usable(e.Clock.Now()); err != nil {
			return err
		}
		if err := e.refreshBounds(tx, tenant, &h); err != nil {
			return err
		}
		const query = `SELECT EXISTS(SELECT id FROM coverage_gap WHERE tenant_id=? AND state='open' AND cause='write')`
		var active bool
		if err := tx.Raw(query, tenant).Scan(&active).Error; err != nil || !active {
			return err
		}
		if err := lockSources(tx, tenant, 7, &h); err != nil {
			return err
		}
		var rows []struct {
			IncidentID, CheckpointID uuid.UUID
			Sources                  int
		}
		if err := tx.Raw(recoverable, h.SourceEpoch, h.SourceEpoch, tenant).Scan(&rows).Error; err != nil {
			return err
		}
		for _, r := range rows {
			if err := resolveIncident(tx, tenant, r.IncidentID, r.CheckpointID, r.Sources); err != nil {
				return err
			}
		}
		return nil
	})
}

// 已有检查点并不代表当前缺位已修复。标准化日志的截点排在向量后一半，序号为帧序号。
// 只有检查点 E 覆盖该实际位置且该分区已连续处理才可关闭。
const recoverable = `SELECT g.incident_id,g.sources,c.id AS checkpoint_id FROM coverage_gap g
 JOIN ingest_progress p ON p.stream=g.watermarks->>'stream' AND p.source_epoch=?
 JOIN ingest_health h ON h.source_epoch=p.source_epoch AND h.source_partition=0
 JOIN LATERAL (SELECT id FROM ingest_checkpoint c WHERE source_epoch=? AND state='ready'
 AND ` + checkpointProof + `
 AND cut_at>=g.updated_at AND events[split_part(p.stream,'_',2)::int+1+CASE WHEN p.stream LIKE 'TELEMETRY%'
 THEN h.partition_count ELSE 0 END]>=(g.watermarks->>'sequence')::bigint
 ORDER BY cut_at LIMIT 1) c ON true
 WHERE g.tenant_id=? AND g.state='open' AND g.cause='write'
 AND p.stream ~ '^(EVENTS|TELEMETRY)_[0-9]+$' AND p.frozen_reason IS NULL
 AND p.contiguous_seq>=(g.watermarks->>'sequence')::bigint AND p.source_epoch=(g.watermarks->>'epoch')::uuid
 ORDER BY g.incident_id LIMIT 100 FOR UPDATE OF g`

func resolveIncident(tx *gorm.DB, tenant, incident, checkpoint uuid.UUID, sources int) error {
	state := "resolved"
	var seq *int64
	if sources&coverage.RawGap != 0 {
		state = "repair"
		seq = new(int64)
		const alloc = `UPDATE data_coverage SET next_repair_seq=next_repair_seq+1,updated_at=now()
 WHERE tenant_id=? AND source='raw' AND product_id IS NULL AND property_path IS NULL RETURNING next_repair_seq`
		if err := one(tx.Raw(alloc, tenant).Scan(seq)); err != nil {
			return err
		}
	}
	const stmt = `UPDATE coverage_gap SET state=?,recovery_id=?,verified_at=clock_timestamp(),
 repair_seq=?,updated_at=now()
 WHERE tenant_id=? AND incident_id=? AND state='open' AND repair_seq IS NULL`
	if err := one(tx.Exec(stmt, state, checkpoint, seq, tenant, incident)); err != nil {
		return err
	}
	return advanceRevision(tx, tenant, sources)
}

// AdvanceLoss 只允许对已关闭旧来源的明确损失推进永久下界。不能产生任何序号凭证。
func (e Evidence) AdvanceLoss(ctx context.Context, tenant, incident uuid.UUID) error {
	return e.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if err := lockSources(tx, tenant, 7, &h); err != nil {
			return err
		}
		var row struct {
			Sources  int
			RangeEnd time.Time
		}
		const query = `SELECT sources,range_end FROM coverage_gap WHERE tenant_id=? AND incident_id=?
 AND state='open' AND cause IN ('retention','missing','epoch') FOR UPDATE`
		if err := one(tx.Raw(query, tenant, incident).Scan(&row)); err != nil {
			return err
		}
		if row.RangeEnd.After(e.Clock.Now().Add(5 * time.Minute)) {
			return biz.ErrCoverageIncomplete
		}
		const update = `UPDATE data_coverage SET loss_through=GREATEST(loss_through,?),
 complete_from=GREATEST(complete_from,?),revision=revision+1,updated_at=now()
 WHERE tenant_id=? AND product_id IS NULL AND property_path IS NULL
 AND (CASE source WHEN 'raw' THEN 1 WHEN 'mirror' THEN 2 ELSE 4 END & ?)<>0`
		if err := tx.Exec(update, row.RangeEnd, row.RangeEnd, tenant, row.Sources).Error; err != nil {
			return err
		}
		const lose = `UPDATE coverage_gap SET state='lost',verified_at=clock_timestamp(),
 status_loss_revision=CASE WHEN sources&4<>0 THEN (SELECT revision FROM data_coverage
 WHERE tenant_id=? AND source='status' AND product_id IS NULL AND property_path IS NULL) END,
 updated_at=now(),updated_by='system:data' WHERE tenant_id=? AND incident_id=?`
		return one(tx.Exec(lose, tenant, tenant, incident))
	})
}
