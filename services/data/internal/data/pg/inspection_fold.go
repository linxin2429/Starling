package pg

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// FoldPage 只取当前可信写代的已公开旧边界，候选页不会先于整个批次被使用。
func (c *Control) FoldPage(ctx context.Context, b inspection.Baseline) ([]inspection.FoldRow, error) {
	if b.FinishedAt.IsZero() || b.Target.IsZero() {
		return nil, biz.ErrCoverageIncomplete
	}
	var rows []struct {
		DeviceID, ProductID uuid.UUID
		CutAt               time.Time
		FoldCursor          []byte
	}
	var result []inspection.FoldRow
	err := c.withTenant(ctx, b.TenantID, func(tx *gorm.DB) error {
		if err := lockBaseline(tx, b, c.Clock.Now()); err != nil {
			return err
		}
		const q = `SELECT device_id,product_id,cut_at,fold_cursor FROM status_prefix
 WHERE tenant_id=? AND source_epoch=? AND device_id>? AND cut_at<?
 AND (bootstrap_batch_id IS NULL OR (bootstrap_batch_id=? AND cut_at=?))
 ORDER BY device_id LIMIT ?`
		res := tx.Raw(q, b.TenantID, b.SourceEpoch, b.FoldAfter, b.Target, b.BatchID, b.CutAt, inspection.FoldDevices)
		if err := res.Scan(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			item := inspection.FoldRow{
				Target: query.Target{ProductID: row.ProductID, DeviceID: row.DeviceID}, CutAt: row.CutAt,
			}
			if len(row.FoldCursor) > 0 {
				err := json.Unmarshal(row.FoldCursor, &item.State, json.RejectUnknownMembers(true))
				if err != nil {
					return err
				}
			}
			result = append(result, item)
		}
		return nil
	})
	return result, err
}

func validFold(item inspection.FoldCommit, now time.Time) bool {
	b, req, p := item.Batch, item.Request, item.State.Next
	return req.TenantID == b.TenantID && req.DeviceID != uuid.Nil && req.ProductID != uuid.Nil &&
		!b.FinishedAt.IsZero() && req.Source == coverage.Status && req.Start.Before(req.End) &&
		req.End.Equal(b.Target) && p.CutAt.Equal(b.Target) && !b.Target.After(now) && p.Valid()
}

// CommitFold 再次检查静止切换、主库覆盖、路由和状态版本，续算时只写候选进度。
func (c *Control) CommitFold(ctx context.Context, item inspection.FoldCommit) error {
	b, req, p := item.Batch, item.Request, item.State.Next
	now := c.Clock.Now().UTC()
	if !validFold(item, now) {
		return biz.ErrCoverageIncomplete
	}
	return c.withTenant(ctx, b.TenantID, func(tx *gorm.DB) error {
		if err := lockBaseline(tx, b, now); err != nil {
			return err
		}
		current, err := c.TxCoverage(ctx, tx, req)
		if err != nil {
			return err
		}
		if current.Epoch != b.SourceEpoch || !analytics.SameProof(item.Proof, current) ||
			!current.Prefix.Valid() || !current.Prefix.CutAt.Equal(req.Start) ||
			current.RouteRevision != b.RouteRevision {
			return biz.ErrCoverageIncomplete
		}
		if item.Complete {
			return storePrefix(tx, &req, &current, &p)
		}
		after := item.State.After
		if after.TS.Before(req.Start) || !after.TS.Before(req.End) || after.MID == uuid.Nil {
			return biz.ErrCoverageIncomplete
		}
		buf, err := json.Marshal(item.State)
		if err != nil {
			return err
		}
		const update = `UPDATE status_prefix SET fold_cursor=?::jsonb,updated_at=?
 WHERE tenant_id=? AND product_id=? AND device_id=? AND source_epoch=? AND status_revision=? AND cut_at=?`
		return one(tx.Exec(update, string(buf), now, b.TenantID, req.ProductID, req.DeviceID,
			b.SourceEpoch, current.Prefix.Revision, req.Start))
	})
}

// FinishFold 未完成时立即归还页租约，完成整轮后六小时再启动下一轮。
func (c *Control) FinishFold(ctx context.Context, b inspection.Baseline, after uuid.UUID, done bool) error {
	now := c.Clock.Now().UTC()
	return c.withTenant(ctx, b.TenantID, func(tx *gorm.DB) error {
		next := now
		if done {
			after = uuid.Nil
			next = next.Add(foldPeriod)
		}
		const q = `UPDATE data_prefix_checkpoint SET next_fold_at=?,fold_after=nullif(?::uuid,?::uuid),
 lease_until=NULL,updated_at=? WHERE tenant_id=? AND batch_id=? AND source_epoch=?
 AND finished_at IS NOT NULL AND lease_version=? AND lease_until>?`
		return checkScanLease(tx.Exec(q, next, after, uuid.Nil, now, b.TenantID, b.BatchID, b.SourceEpoch,
			b.LeaseVersion, now))
	})
}
