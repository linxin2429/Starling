package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// Outage 在时序写入熔断时立即阻断共享分区。零号分区先加锁，避免同一故障生成不同编号。
func (j *Journal) Outage(ctx context.Context) error {
	return j.transaction(ctx, func(tx *gorm.DB) error {
		return j.interrupt(tx, false)
	})
}

// detectStale 覆盖进程中断、主库失联或启动晚于上一轮健康有效期的情况。
// 第一次激活尚无健康时刻，此时仅按切换基线确认进度。
func (j *Journal) detectStale(tx *gorm.DB) error {
	return j.interrupt(tx, true)
}

func (j *Journal) interrupt(tx *gorm.DB, stale bool) error {
	const query = `SELECT source_partition FROM ingest_health
        WHERE source_epoch=? AND source_partition=0 AND NOT frozen AND NOT hard_loss
        AND (incident_id IS NULL OR NOT ? AND resumed_at IS NOT NULL)
        AND (NOT ? OR checked_at<clock_timestamp()-interval '15 seconds') FOR UPDATE`
	var p int
	result := tx.Raw(query, j.Epoch, stale, stale).Scan(&p)
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	const update = `UPDATE ingest_health SET blocked=true,incident_id=?,
        unavailable_since=COALESCE(unavailable_since,checked_at,source_from),
        resumed_at=NULL,recovery_id=NULL,recovery_tenant=NULL,revision=revision+1,updated_at=now()
        WHERE source_epoch=? AND NOT hard_loss AND NOT frozen`
	return tx.Exec(update, idgen.New(), j.Epoch).Error
}

// confirmWrite 和同批真实 EVENTS 序号确认同事务。INFO、SELECT、模拟事件及无落表目标均不能开启恢复。
func (j *Journal) confirmWrite(tx *gorm.DB, written bool) error {
	if !written {
		return nil
	}
	if err := j.detectStale(tx); err != nil {
		return err
	}
	const mark = `UPDATE ingest_health SET resumed_at=clock_timestamp(),updated_at=now()
        WHERE source_epoch=? AND source_partition=0 AND incident_id IS NOT NULL
        AND resumed_at IS NULL AND NOT hard_loss AND NOT frozen`
	return tx.Exec(mark, j.Epoch).Error
}

type outage struct {
	IncidentID, RecoveryID, RecoveryTenant uuid.UUID
	ResumedAt, CutAt                       time.Time
	Events                                 seqs
}

const outagePage = 64

// Resume 在首个覆盖事故事实恢复时刻的检查点可用后，按路由逐租户登记事故并分配修复号。
// 事故和租户游标在同一事务推进。全部登记前平台仍阻断严格计算。
func (j *Journal) Resume(ctx context.Context, lease int64) error {
	var state outage
	var tenants []uuid.UUID
	err := j.leased(ctx, lease, func(tx *gorm.DB) error {
		if err := j.recovery(tx, &state); err != nil || state.RecoveryID == uuid.Nil {
			return err
		}
		const query = `SELECT id FROM tenant_storage WHERE id>? AND created_at<=? ORDER BY id LIMIT ?`
		return tx.Raw(query, state.RecoveryTenant, state.CutAt, outagePage).Scan(&tenants).Error
	})
	if err != nil || state.RecoveryID == uuid.Nil {
		return err
	}
	for _, tenant := range tenants {
		if err := j.resumeTenant(ctx, lease, &state, tenant); err != nil {
			return err
		}
		state.RecoveryTenant = tenant
	}
	if len(tenants) == outagePage {
		return nil
	}
	return j.finishResume(ctx, lease, &state)
}

func (j *Journal) recovery(tx *gorm.DB, state *outage) error {
	const query = `SELECT h.incident_id,h.resumed_at,h.recovery_tenant,c.id AS recovery_id,c.cut_at,c.events
        FROM ingest_health h JOIN LATERAL
        (SELECT id,cut_at,events,state,` + checkpointProof + ` AS proven FROM ingest_checkpoint c
         WHERE source_epoch=h.source_epoch AND cut_at>=h.resumed_at ORDER BY cut_at LIMIT 1) c ON true
        WHERE h.source_epoch=? AND h.source_partition=0 AND h.incident_id IS NOT NULL
        AND h.resumed_at IS NOT NULL AND c.state='ready' AND c.proven
        AND (h.recovery_id IS NULL OR h.recovery_id=c.id)
        AND NOT EXISTS (SELECT 1 FROM ingest_health WHERE hard_loss OR frozen)`
	res := tx.Raw(query, j.Epoch).Scan(state)
	if res.Error != nil || res.RowsAffected == 0 {
		return res.Error
	}
	if len(state.Events) != j.Partitions && len(state.Events) != 2*j.Partitions {
		return coverage.ErrIdentity
	}
	const pin = `UPDATE ingest_health SET recovery_id=?,updated_at=now()
        WHERE source_epoch=? AND source_partition=0 AND incident_id=?`
	return one(tx.Exec(pin, state.RecoveryID, j.Epoch, state.IncidentID))
}

func (j *Journal) resumeTenant(ctx context.Context, lease int64, state *outage, tenant uuid.UUID) error {
	return j.leased(db.WithTenant(ctx, tenant.String()), lease, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if err := lockSources(tx, tenant, 7, &h); err != nil {
			return err
		}
		// 未逐条核实的补报从本代最早时间起算，末端包含允许超前量和时钟容差。
		const save = `INSERT INTO coverage_gap(id,tenant_id,incident_id,sources,range_start,range_end,
            cause,state,watermarks) VALUES (?,?,?,7,?,?,'write','open',
            jsonb_build_object('epoch',?::uuid,'events',?::bigint[],'resumed_at',?::timestamptz))`
		if err := one(tx.Exec(save, idgen.New(), tenant, state.IncidentID, h.SourceFrom,
			state.CutAt.Add(302*time.Second), j.Epoch, state.Events, state.ResumedAt)); err != nil {
			return err
		}
		if err := resolveIncident(tx, tenant, state.IncidentID, state.RecoveryID, 7); err != nil {
			return err
		}
		const advance = `UPDATE ingest_health SET recovery_tenant=?,updated_at=now()
            WHERE source_epoch=? AND source_partition=0 AND incident_id=? AND recovery_id=?
            AND COALESCE(recovery_tenant,?::uuid)=? AND NOT hard_loss`
		return one(tx.Exec(advance, tenant, j.Epoch, state.IncidentID, state.RecoveryID,
			uuid.Nil, state.RecoveryTenant))
	})
}

func (j *Journal) finishResume(ctx context.Context, lease int64, state *outage) error {
	return j.leased(ctx, lease, func(tx *gorm.DB) error {
		const resume = `UPDATE ingest_health SET incident_id=NULL,blocked=false,unavailable_since=NULL,
            resumed_at=NULL,recovery_id=NULL,recovery_tenant=NULL,revision=revision+1,updated_at=now()
            WHERE source_epoch=? AND incident_id=? AND NOT hard_loss AND NOT frozen
            AND checked_at>=clock_timestamp()-interval '15 seconds'
            AND EXISTS (SELECT 1 FROM ingest_health WHERE source_partition=0 AND recovery_id=?
            AND COALESCE(recovery_tenant,?::uuid)=?)`
		res := tx.Exec(resume, j.Epoch, state.IncidentID, state.RecoveryID, uuid.Nil, state.RecoveryTenant)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != int64(j.Partitions) {
			return coverage.ErrEvidence
		}
		return nil
	})
}
