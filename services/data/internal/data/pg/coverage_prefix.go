package pg

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

type prefixRow struct {
	DeviceID, ProductID, SourceEpoch uuid.UUID
	Epoch, Rank, StatusRevision      int64
	StatusGapRevision                int64
	CutAt, EffectiveAt               time.Time
	EmptyPrefix                      bool
}

func (r *prefixRow) prefix() coverage.Prefix {
	return coverage.Prefix{
		Verified: !r.CutAt.IsZero(), Epoch: r.Epoch, Rank: r.Rank,
		Revision: r.StatusRevision, CutAt: r.CutAt, EffectiveAt: r.EffectiveAt,
	}
}

const prefixSQL = `SELECT device_id,product_id,source_epoch,epoch,rank,status_revision,
 cut_at,effective_at,empty_prefix,status_gap_revision FROM status_prefix WHERE tenant_id=? AND device_id=?`

func readPrefix(tx *gorm.DB, req *coverage.Request, out *coverage.Snapshot) error {
	var row prefixRow
	// 静止期的设备分页结果只有整批闭合后才对读者可见。writer 只需维护行修订，不读取 API 的批次元数据。
	const published = prefixSQL + ` AND (bootstrap_batch_id IS NULL OR EXISTS (
        SELECT 1 FROM data_prefix_checkpoint c WHERE c.tenant_id=status_prefix.tenant_id
        AND c.source_epoch=status_prefix.source_epoch AND c.batch_id=status_prefix.bootstrap_batch_id
        AND c.cut_at=status_prefix.cut_at AND c.finished_at IS NOT NULL))`
	if err := tx.Raw(published, req.TenantID, req.DeviceID).Scan(&row).Error; err != nil {
		return err
	}
	p := row.prefix()
	out.Prefix.Revision = p.Revision
	if row.DeviceID != uuid.Nil && (row.ProductID != req.ProductID || row.SourceEpoch != out.Epoch) {
		return biz.ErrCoverageIncomplete
	}
	if !p.Verified && !req.CreatedAt.IsZero() && !req.CreatedAt.Before(out.CompleteFrom) {
		p.CutAt = req.CreatedAt.UTC().Truncate(time.Millisecond)
		p.Verified = true
	}
	if p.Verified && !row.valid(p) {
		return biz.ErrCoverageIncomplete
	}
	if coversPrefixTime(&p, req.Start, out.CompleteFrom) {
		if blocked, err := statusPrefixBlocked(tx, req, p.CutAt, row.StatusGapRevision); err != nil || blocked {
			return err
		}
		out.Prefix = p
	}
	return nil
}

func coversPrefixTime(p *coverage.Prefix, start, lower time.Time) bool {
	return p.Verified && !p.CutAt.Before(lower) && (start.IsZero() || !p.CutAt.After(start))
}

// K 前迟到的缺口也可能改变胜出的连接代次。核实补写后可重新读前缀，已确认损失
// 则要有更新的静止切点。恰在 K 的变化只交给原始区间的缺口检查。
func statusPrefixBlocked(tx *gorm.DB, req *coverage.Request, cut time.Time, revision int64) (bool, error) {
	if cut.Equal(req.CreatedAt) {
		return false, nil
	}
	const prior = `SELECT EXISTS (SELECT 1 FROM coverage_gap WHERE tenant_id=? AND sources&4<>0
 AND (product_id IS NULL OR product_id=?) AND (device_id IS NULL OR device_id=?)
 AND (state='open' OR (state='lost' AND
 (verified_at IS NULL OR watermarks->>'epoch' IS NULL OR status_loss_revision IS NULL
 OR ?::bigint=0 OR status_loss_revision>?)))
 AND range_start<? AND range_end>?)`
	var blocked bool
	err := tx.Raw(prior, req.TenantID, req.ProductID, req.DeviceID, revision, revision,
		cut, req.CreatedAt).Scan(&blocked).Error
	return blocked, err
}

func (r prefixRow) valid(p coverage.Prefix) bool {
	return p.Valid() && (r.DeviceID == uuid.Nil || r.EmptyPrefix == (p.Epoch == 0))
}

func optionalTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// SavePrefix 以主库当前状态修订、路由、来源覆盖的比较结果提交下一条基线。
// 相同时间戳的 STATUS 仍在截点后的原始段处理。
func (e Evidence) SavePrefix(ctx context.Context, req coverage.Request,
	prev coverage.Snapshot, next coverage.Prefix,
) error {
	if req.Source != coverage.Status || req.DeviceID == uuid.Nil || req.ProductID == uuid.Nil || !next.Valid() ||
		next.CutAt.Before(prev.CompleteFrom) || next.CutAt.Before(prev.Prefix.CutAt) ||
		next.CutAt.After(e.Clock.Now()) {
		return biz.ErrCoverageIncomplete
	}
	return e.withTenant(ctx, req.TenantID, func(tx *gorm.DB) error {
		current, err := e.TxCoverage(ctx, tx, req)
		if err != nil {
			return err
		}
		if current.Epoch != prev.Epoch || current.Revision != prev.Revision ||
			current.RouteRevision != prev.RouteRevision || current.Prefix.Revision != prev.Prefix.Revision ||
			next.CutAt.Before(current.CompleteFrom) {
			return biz.ErrCoverageIncomplete
		}
		return storePrefix(tx, &req, &current, &next)
	})
}

func storePrefix(tx *gorm.DB, req *coverage.Request, current *coverage.Snapshot, next *coverage.Prefix) error {
	source := "device"
	if current.Prefix.Verified {
		source = "fold"
	}
	if current.Prefix.Revision == 0 {
		const insert = `INSERT INTO status_prefix(id,tenant_id,device_id,product_id,source_epoch,cut_at,
 epoch,rank,effective_at,empty_prefix,source,coverage_revision,route_revision)
 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,device_id) DO NOTHING`
		return one(tx.Exec(insert, idgen.New(), req.TenantID, req.DeviceID, req.ProductID, current.Epoch, next.CutAt,
			next.Epoch, next.Rank, optionalTime(next.EffectiveAt), next.Epoch == 0, source,
			current.Revision, current.RouteRevision))
	}
	const update = `UPDATE status_prefix SET cut_at=?,epoch=?,rank=?,effective_at=?,empty_prefix=?,source=?,
 coverage_revision=?,route_revision=?,status_revision=status_revision+1,fold_cursor=NULL,
 bootstrap_batch_id=NULL,updated_at=now()
 WHERE tenant_id=? AND device_id=? AND product_id=? AND status_revision=? AND source_epoch=?
 AND (cut_at IS NULL OR cut_at<=?)`
	return one(tx.Exec(update, next.CutAt, next.Epoch, next.Rank, optionalTime(next.EffectiveAt), next.Epoch == 0,
		source, current.Revision, current.RouteRevision, req.TenantID, req.DeviceID, req.ProductID,
		current.Prefix.Revision, current.Epoch, next.CutAt))
}

// Observe 在 EVENTS 序号置位之前分租户提交。即使进度事务失败重投，前缀的最大对也不会回退。
func (e Evidence) Observe(ctx context.Context, epoch uuid.UUID, items []coverage.Observation) error {
	slices.SortFunc(items, func(a, b coverage.Observation) int {
		if a.TenantID != b.TenantID {
			return slices.Compare(a.TenantID[:], b.TenantID[:])
		}
		return slices.Compare(a.DeviceID[:], b.DeviceID[:])
	})
	for len(items) > 0 {
		n := 1
		for n < len(items) && items[n].TenantID == items[0].TenantID {
			n++
		}
		late := 0
		if err := e.withTenant(ctx, items[0].TenantID, func(tx *gorm.DB) error {
			return observeTenant(tx, epoch, items[:n], &late)
		}); err != nil {
			return err
		}
		if e.StatusUpdated != nil {
			for range late {
				e.StatusUpdated(ctx, "late")
			}
		}
		items = items[n:]
	}
	return nil
}

func observeTenant(tx *gorm.DB, epoch uuid.UUID, items []coverage.Observation, late *int) error {
	// 同租户 writer 之间共享，在锁设备行之前与首次整批发布互斥。
	const gate = `SELECT pg_advisory_xact_lock_shared(hashtextextended('data.status_prefix/'||?::text,0))`
	if err := tx.Exec(gate, items[0].TenantID.String()).Error; err != nil {
		return err
	}
	h, err := activeEpoch(tx)
	if err != nil {
		return err
	}
	if h.SourceEpoch != epoch {
		return coverage.ErrEvidence
	}
	for len(items) > 0 {
		n := 1
		for n < len(items) && items[n].DeviceID == items[0].DeviceID {
			n++
		}
		if err := observeDevice(tx, epoch, items[:n], late); err != nil {
			return err
		}
		items = items[n:]
	}
	return nil
}

func observeDevice(tx *gorm.DB, epoch uuid.UUID, items []coverage.Observation, late *int) error {
	first := items[0]
	const insert = `INSERT INTO status_prefix(id,tenant_id,device_id,product_id,source_epoch,source)
 VALUES (?,?,?,?,?,'pending') ON CONFLICT (tenant_id,device_id) DO NOTHING`
	if err := tx.Exec(insert, idgen.New(), first.TenantID, first.DeviceID, first.ProductID, epoch).Error; err != nil {
		return err
	}
	var row prefixRow
	if err := one(tx.Raw(prefixSQL+" FOR UPDATE", first.TenantID, first.DeviceID).Scan(&row)); err != nil {
		return err
	}
	p := row.prefix()
	if row.SourceEpoch != epoch || p.Verified && !p.Valid() {
		return coverage.ErrEvidence
	}
	for _, o := range items {
		if o.DeviceID == uuid.Nil || o.ProductID == uuid.Nil || o.ProductID != row.ProductID {
			return coverage.ErrEvidence
		}
		if err := p.Observe(o); err != nil {
			return err
		}
	}
	if p.Epoch != row.Epoch || p.Rank != row.Rank || !p.EffectiveAt.Equal(row.EffectiveAt) {
		*late++
	}
	const update = `UPDATE status_prefix SET epoch=?,rank=?,effective_at=?,empty_prefix=?,
 status_revision=status_revision+1,fold_cursor=NULL,updated_at=now()
 WHERE tenant_id=? AND device_id=? AND source_epoch=? AND status_revision=?`
	return one(tx.Exec(update, p.Epoch, p.Rank, optionalTime(p.EffectiveAt), p.Epoch == 0,
		first.TenantID, first.DeviceID,
		epoch, row.StatusRevision))
}
