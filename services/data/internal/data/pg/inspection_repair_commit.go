package pg

import (
	"context"
	"math"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

func matchRepairSeeds(r inspection.PrefixRepair, cut time.Time, seeds []inspection.Seed) bool {
	if len(seeds) != len(r.DeviceIDs) {
		return false
	}
	pending := make(map[uuid.UUID]bool, len(r.DeviceIDs))
	for _, id := range r.DeviceIDs {
		pending[id] = true
	}
	for i := range seeds {
		seed := &seeds[i]
		if !pending[seed.DeviceID] || seed.ProductID == uuid.Nil || seed.Creation || seed.CreatedAt.IsZero() ||
			!seed.CreatedAt.Before(cut) || !seed.Prefix.Valid() || !seed.Prefix.CutAt.Equal(cut) {
			return false
		}
		delete(pending, seed.DeviceID)
	}
	return true
}

// CommitRepair 排除在途状态写和折叠。已有可信前缀一律保留，重复执行不得推进有效期。
func (c *Control) CommitRepair(ctx context.Context, r inspection.PrefixRepair,
	point inspection.RepairPoint, seeds []inspection.Seed,
) (int, error) {
	if err := r.Validate(); err != nil {
		return 0, err
	}
	if !matchRepairSeeds(r, point.CutAt, seeds) {
		return 0, biz.ErrCoverageIncomplete
	}
	var n int
	err := c.withTenant(ctx, r.TenantID, func(tx *gorm.DB) error {
		n = 0
		if err := c.lockRepair(ctx, tx, r, point); err != nil {
			return err
		}
		for i := range seeds {
			written, err := c.repairDevice(ctx, tx, r, point, &seeds[i])
			if err != nil {
				return err
			}
			if written {
				n++
			}
		}
		if n == 0 {
			return nil
		}
		if _, err := verifyRepairCut(tx, r, c.Clock.Now()); err != nil {
			return err
		}
		return c.inspectionAudit(ctx, tx, r.TenantID, r.CheckpointID, "status_prefix", "repaired", int64(n))
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

func (c *Control) lockRepair(ctx context.Context, tx *gorm.DB, r inspection.PrefixRepair,
	point inspection.RepairPoint,
) error {
	if err := lockSeedCommit(tx, r.TenantID); err != nil {
		return err
	}
	var current inspection.RepairPoint
	if err := c.repairPoint(ctx, tx, r, &current); err != nil {
		return err
	}
	if !sameRepairPoint(point, current) {
		return biz.ErrCoverageIncomplete
	}
	return nil
}

func (c *Control) repairDevice(ctx context.Context, tx *gorm.DB, r inspection.PrefixRepair,
	point inspection.RepairPoint, seed *inspection.Seed,
) (bool, error) {
	req := coverage.Request{
		TenantID: r.TenantID, DeviceID: seed.DeviceID, ProductID: seed.ProductID,
		CreatedAt: seed.CreatedAt, Source: coverage.Status, End: c.Clock.Now().UTC(),
	}
	current, err := c.TxCoverage(ctx, tx, req)
	if err != nil {
		return false, err
	}
	if current.Epoch != r.SourceEpoch || current.Prefix.Revision != point.Versions[seed.DeviceID] ||
		point.CutAt.Before(current.CompleteFrom) {
		return false, biz.ErrCoverageIncomplete
	}
	if current.Prefix.Verified {
		return false, nil
	}
	// 受控静止点只允许越过已核实的历史损失，未决缺口即使在保留期以前也不能跳过。
	blocked, err := statusPrefixBlocked(tx, &req, point.CutAt, math.MaxInt64)
	if err != nil {
		return false, err
	}
	if blocked {
		return false, biz.ErrCoverageIncomplete
	}
	next := seed.Prefix
	if current.Prefix.Revision > 0 {
		if err := guardRepairEpoch(tx, &req, &next); err != nil {
			return false, err
		}
	}
	if err := storePrefix(tx, &req, &current, &next); err != nil {
		return false, err
	}
	const mark = `UPDATE status_prefix p SET status_gap_revision=c.revision,updated_at=?,updated_by='system:data'
 FROM data_coverage c WHERE p.tenant_id=? AND p.device_id=? AND c.tenant_id=p.tenant_id
 AND c.source='status' AND c.product_id IS NULL AND c.property_path IS NULL AND c.source_epoch=p.source_epoch`
	return true, one(tx.Exec(mark, c.Clock.Now().UTC(), r.TenantID, seed.DeviceID))
}

// 旧段虽已不可读，高连接代次和同一对的首次变化时刻仍不可回退或续期。
func guardRepairEpoch(tx *gorm.DB, req *coverage.Request, next *coverage.Prefix) error {
	var old prefixRow
	if err := one(tx.Raw(prefixSQL+" FOR UPDATE", req.TenantID, req.DeviceID).Scan(&old)); err != nil {
		return err
	}
	if old.Epoch > next.Epoch || old.Epoch == next.Epoch && old.Rank > next.Rank || old.CutAt.After(next.CutAt) {
		return biz.ErrCoverageIncomplete
	}
	if old.Epoch > 0 && old.Epoch == next.Epoch && old.Rank == next.Rank && old.EffectiveAt.Before(next.EffectiveAt) {
		next.EffectiveAt = old.EffectiveAt
	}
	if !next.Valid() {
		return biz.ErrCoverageIncomplete
	}
	return nil
}
