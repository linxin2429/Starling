package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

const (
	foldPeriod    = 6 * time.Hour
	baselineLease = 90 * time.Second
)

func roundUp(t time.Time, d time.Duration) time.Time {
	start := t.UTC().Truncate(d)
	if start.Before(t) {
		return start.Add(d)
	}
	return start
}

func claimBaselineLease(tx *gorm.DB, tenant uuid.UUID, now time.Time, b *inspection.Baseline) error {
	const active = `SELECT EXISTS(SELECT 1 FROM data_prefix_checkpoint WHERE tenant_id=?
 AND (lease_until>? OR next_fold_at>?))`
	var busy bool
	if err := tx.Raw(active, tenant, now, now).Scan(&busy).Error; err != nil || busy {
		return err
	}
	h, err := activeEpoch(tx)
	if err != nil {
		return err
	}
	// writer 先登记激活记录，再等所有消费者建好后第一次采样。等待期间既不发租约，
	// 也不把正常启动记成一次巡检失败。已采样后超时、冻结或损失仍返回原错误。
	if h.Latest.IsZero() && h.Blocked && !h.HardLoss {
		var incident bool
		const pending = "SELECT EXISTS(SELECT 1 FROM ingest_health WHERE incident_id IS NOT NULL)"
		if err := tx.Raw(pending).Scan(&incident).Error; err != nil || !incident {
			return err
		}
	}
	if err := h.usable(now); err != nil {
		return err
	}
	cut := roundUp(h.SourceFrom, time.Millisecond)
	if cut.After(now) {
		return biz.ErrCoverageIncomplete
	}
	const create = `INSERT INTO data_prefix_checkpoint(id,tenant_id,source_epoch,cut_at,batch_id,next_fold_at)
 VALUES(?,?,?,?,?,?) ON CONFLICT(tenant_id) DO NOTHING`
	if err := tx.Exec(create, idgen.New(), tenant, h.SourceEpoch, cut, idgen.New(), now).Error; err != nil {
		return err
	}
	const claim = `UPDATE data_prefix_checkpoint SET lease_version=lease_version+1,lease_until=?,
 batch_id=CASE WHEN finished_at IS NULL THEN ?::uuid ELSE batch_id END,
 device_count=CASE WHEN finished_at IS NULL THEN 0 ELSE device_count END,updated_at=?
 WHERE tenant_id=? AND source_epoch=? AND next_fold_at<=? AND (lease_until IS NULL OR lease_until<=?)
 RETURNING tenant_id,source_epoch,batch_id,cut_at,lease_version,finished_at,fold_after`
	res := tx.Raw(claim, now.Add(baselineLease), idgen.New(), now, tenant, h.SourceEpoch, now, now).Scan(b)
	if res.Error != nil || res.RowsAffected == 0 {
		return res.Error
	}
	return nil
}

// ClaimBaseline 对未完成的批次换号重做。已完成时只推进折叠，绝不重新拿当前状态覆盖历史。
func (c *Control) ClaimBaseline(ctx context.Context, tenant uuid.UUID) (inspection.Baseline, error) {
	var b inspection.Baseline
	now := c.Clock.Now().UTC().Truncate(time.Millisecond)
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		if err := claimBaselineLease(tx, tenant, now, &b); err != nil || b.BatchID == uuid.Nil {
			return err
		}
		if b.FinishedAt.IsZero() {
			proof, checkErr := c.seedProof(ctx, tx, b)
			if checkErr != nil {
				return checkErr
			}
			b.Revision, b.RouteRevision = proof.Revision, proof.RouteRevision
			return c.inspectionAudit(ctx, tx, tenant, b.BatchID, "status_prefix", "collecting", 0)
		}
		r, err := c.inspectionRoute(tx, tenant)
		if err != nil {
			return err
		}
		lower, _ := r.Bounds(c.Catalog, now.Add(foldPeriod), route.Status)
		b.Target = roundUp(lower, foldPeriod)
		if b.Target.After(now) {
			b.Target = now
		}
		b.RouteRevision = r.Revision
		return nil
	})
	return b, err
}

func (c *Control) seedProof(ctx context.Context, tx *gorm.DB, b inspection.Baseline) (coverage.Snapshot, error) {
	req := coverage.Request{TenantID: b.TenantID, Source: coverage.Status, Start: b.CutAt}
	proof, err := c.TxCoverage(ctx, tx, req)
	if err != nil {
		return proof, err
	}
	if proof.Epoch != b.SourceEpoch {
		return proof, biz.ErrCoverageIncomplete
	}
	// 不能用默认快照掩盖某台设备的未决缺口。换代已核清的永久损失只能从新 K 后重新证明。
	const pending = `SELECT EXISTS(SELECT 1 FROM coverage_gap WHERE tenant_id=? AND sources&4<>0
 AND range_start<? AND (state='open' OR (state='lost' AND
 (range_end>? OR verified_at IS NULL OR status_loss_revision IS NULL OR watermarks->>'epoch' IS NULL
 OR watermarks->>'epoch'=?))))`
	var gap bool
	if err := tx.Raw(pending, b.TenantID, b.CutAt, b.CutAt, b.SourceEpoch.String()).Scan(&gap).Error; err != nil {
		return proof, err
	}
	if gap {
		return proof, biz.ErrCoverageIncomplete
	}
	return proof, nil
}

func lockBaseline(tx *gorm.DB, b inspection.Baseline, now time.Time) error {
	const lock = `UPDATE data_prefix_checkpoint SET lease_until=?,updated_at=?
 WHERE tenant_id=? AND batch_id=? AND source_epoch=? AND lease_version=? AND lease_until>?
 AND cut_at=? AND (finished_at IS NULL)=?`
	return checkScanLease(tx.Exec(lock, now.Add(baselineLease), now, b.TenantID, b.BatchID, b.SourceEpoch,
		b.LeaseVersion, now, b.CutAt, b.FinishedAt.IsZero()))
}

// 首次发布在任何设备行锁之前先排除同租户在途观察。正常滚动只核对逐设备版本。
func lockSeedCommit(tx *gorm.DB, tenant uuid.UUID) error {
	const gate = `SELECT pg_try_advisory_xact_lock(hashtextextended('data.status_prefix/'||?::text,0))`
	var held bool
	if err := tx.Raw(gate, tenant.String()).Scan(&held).Error; err != nil {
		return err
	}
	if !held {
		return biz.ErrCoverageIncomplete
	}
	return nil
}

func (c *Control) validateSeedPage(ctx context.Context, tx *gorm.DB, b inspection.Baseline,
	now time.Time, final bool,
) error {
	if final && b.FinishedAt.IsZero() {
		if err := lockSeedCommit(tx, b.TenantID); err != nil {
			return err
		}
	}
	if err := lockBaseline(tx, b, now); err != nil {
		return err
	}
	if b.FinishedAt.IsZero() {
		proof, err := c.seedProof(ctx, tx, b)
		if err != nil {
			return err
		}
		if proof.Revision != b.Revision || proof.RouteRevision != b.RouteRevision {
			return biz.ErrCoverageIncomplete
		}
	}
	return nil
}

// StageBaseline 把候选设备锁在本次租约和冻结批号下。每页只写本页的状态和计数。
func (c *Control) StageBaseline(ctx context.Context, b inspection.Baseline, seeds []inspection.Seed, final bool) error {
	if len(seeds) > inspection.PageSize || b.BatchID == uuid.Nil {
		return biz.ErrCoverageIncomplete
	}
	now := c.Clock.Now().UTC().Truncate(time.Millisecond)
	return c.withTenant(ctx, b.TenantID, func(tx *gorm.DB) error {
		if err := c.validateSeedPage(ctx, tx, b, now, final); err != nil {
			return err
		}
		n, err := insertSeeds(tx, b, seeds, now)
		if err != nil || !b.FinishedAt.IsZero() {
			return err
		}
		const count = `UPDATE data_prefix_checkpoint SET device_count=device_count+? WHERE tenant_id=? AND batch_id=?`
		if err = one(tx.Exec(count, n, b.TenantID, b.BatchID)); err != nil || !final {
			return err
		}
		return c.sealBaseline(ctx, tx, b, now)
	})
}

func (c *Control) sealBaseline(ctx context.Context, tx *gorm.DB, b inspection.Baseline, now time.Time) error {
	// writer 每次成功写入都会清空候选标记。只有整个批次仍完整才能一次性放行，避免暴露半页。
	const seal = `UPDATE data_prefix_checkpoint AS c SET finished_at=?,lease_until=NULL,next_fold_at=?
 WHERE tenant_id=? AND batch_id=? AND finished_at IS NULL AND device_count=(
 SELECT count(*) FROM status_prefix p WHERE p.tenant_id=c.tenant_id AND p.bootstrap_batch_id=c.batch_id
 AND p.cut_at=c.cut_at AND p.source_epoch=c.source_epoch AND fold_cursor='{"Seed":true}'::jsonb)
 RETURNING device_count`
	var count int64
	if err := one(tx.Raw(seal, now, now, b.TenantID, b.BatchID).Scan(&count)); err != nil {
		return err
	}
	return c.inspectionAudit(ctx, tx, b.TenantID, b.BatchID, "status_prefix", "published", count)
}
