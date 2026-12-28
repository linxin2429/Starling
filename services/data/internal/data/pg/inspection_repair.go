package pg

import (
	"context"
	"maps"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

type quietCut struct {
	CutAt          time.Time
	Uplink, Events seqs
	RetrySeq       int64
}

// 静止期间 U、R、E 各自的连续位置、已采样尾和选定截点必须逐一相等。
func (cut quietCut) drained(tx *gorm.DB, epoch uuid.UUID) error {
	required := map[string]int64{mq.StreamScriptRetry: cut.RetrySeq}
	for p := range cut.Uplink {
		required[mq.PartitionStreamName(mq.StreamUplink, p)] = cut.Uplink[p]
		required[mq.PartitionStreamName(mq.StreamEvents, p)] = cut.Events[p]
	}
	var rows []struct {
		Stream                 string
		TailSeq, ContiguousSeq int64
	}
	const complete = `SELECT stream,tail_seq,contiguous_seq FROM ingest_progress
 WHERE source_epoch=? AND frozen_reason IS NULL`
	if err := tx.Raw(complete, epoch).Scan(&rows).Error; err != nil {
		return err
	}
	if len(rows) != len(required) {
		return biz.ErrCoverageIncomplete
	}
	for _, r := range rows {
		target, ok := required[r.Stream]
		if !ok || r.TailSeq != target || r.ContiguousSeq != target {
			return biz.ErrCoverageIncomplete
		}
	}
	return nil
}

func verifyRepairCut(tx *gorm.DB, r inspection.PrefixRepair, now time.Time) (time.Time, error) {
	var cut quietCut
	const checkpoint = `SELECT c.cut_at,c.uplink,c.events,c.retry_seq FROM ingest_checkpoint c
 JOIN ingest_health h ON h.source_epoch=c.source_epoch AND h.source_partition=0
 WHERE c.id=? AND c.source_epoch=? AND c.state='ready' AND ` + checkpointProof + `
 AND c.retry_seq IS NOT NULL AND cardinality(c.uplink)=h.partition_count
 AND cardinality(c.events)=h.partition_count AND c.cut_at BETWEEN ? AND ?
 AND c.cut_at>h.source_from AND c.observed_at<=h.checked_at`
	res := tx.Raw(checkpoint, r.CheckpointID, r.SourceEpoch, now.Add(-15*time.Minute), now).Scan(&cut)
	if res.Error != nil {
		return time.Time{}, res.Error
	}
	if res.RowsAffected != 1 || !cut.CutAt.Equal(cut.CutAt.Truncate(time.Millisecond)) {
		return time.Time{}, biz.ErrCoverageIncomplete
	}
	return cut.CutAt, cut.drained(tx, r.SourceEpoch)
}

func (c *Control) repairPoint(ctx context.Context, tx *gorm.DB, r inspection.PrefixRepair,
	point *inspection.RepairPoint,
) error {
	now := c.Clock.Now().UTC().Truncate(time.Millisecond)
	// 与静止首批及常规折叠共用单租户租约。这里只短时锁住已完成的登记行，不跨 RPC 持锁。
	const lease = `SELECT lease_version FROM data_prefix_checkpoint WHERE tenant_id=? AND source_epoch=?
 AND finished_at IS NOT NULL AND (lease_until IS NULL OR lease_until<=?) FOR UPDATE`
	if err := one(tx.Raw(lease, r.TenantID, r.SourceEpoch, now).Scan(&point.LeaseVersion)); err != nil {
		return err
	}
	cut, err := verifyRepairCut(tx, r, now)
	if err != nil {
		return err
	}
	req := coverage.Request{TenantID: r.TenantID, Source: coverage.Status, Start: cut, End: now}
	proof, err := c.TxCoverage(ctx, tx, req)
	if err != nil {
		return err
	}
	if proof.Epoch != r.SourceEpoch {
		return biz.ErrCoverageIncomplete
	}
	point.CutAt, point.Revision, point.RouteRevision = cut, proof.Revision, proof.RouteRevision
	point.Versions = make(map[uuid.UUID]int64, len(r.DeviceIDs))
	const versions = `SELECT device_id,status_revision FROM status_prefix WHERE tenant_id=? AND device_id IN ?`
	var rows []struct {
		DeviceID       uuid.UUID
		StatusRevision int64
	}
	if err := tx.Raw(versions, r.TenantID, r.DeviceIDs).Scan(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		point.Versions[row.DeviceID] = row.StatusRevision
	}
	return nil
}

// CheckRepair 在读取设备主库前记录已证的流边界、租户修订和设备版本。
func (c *Control) CheckRepair(ctx context.Context, r inspection.PrefixRepair) (inspection.RepairPoint, error) {
	var out inspection.RepairPoint
	if err := r.Validate(); err != nil {
		return out, err
	}
	err := c.withTenant(ctx, r.TenantID, func(tx *gorm.DB) error { return c.repairPoint(ctx, tx, r, &out) })
	return out, err
}

func sameRepairPoint(before, after inspection.RepairPoint) bool {
	return before.CutAt.Equal(after.CutAt) && before.Revision == after.Revision &&
		before.RouteRevision == after.RouteRevision &&
		before.LeaseVersion == after.LeaseVersion && maps.Equal(before.Versions, after.Versions)
}
