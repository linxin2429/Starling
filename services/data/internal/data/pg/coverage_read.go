package pg

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

type readRecord struct {
	ReadID, BindingID, VersionID, OccurrenceID, SourceEpoch, CheckpointID uuid.UUID
	Correction                                                            bool
	WindowStart, WindowEnd, AcceptedAt, Deadline, CutAt                   time.Time
	Uplink                                                                seqs
}

func (r *readRecord) same(req *coverage.Read) bool {
	return r.ReadID == req.ReadID && r.BindingID == req.BindingID && r.VersionID == req.VersionID &&
		r.OccurrenceID == req.OccurrenceID && r.Correction == req.Correction &&
		r.WindowStart.Equal(req.Start) && r.WindowEnd.Equal(req.End)
}

func validRead(req *coverage.Read, at, now time.Time) bool {
	return !at.After(now.Add(2*time.Second)) && req.BindingID != uuid.Nil && req.VersionID != uuid.Nil &&
		req.OccurrenceID != uuid.Nil && req.Start.Before(req.End) && !req.End.After(now)
}

// Pin 即使首个目标尚未完成，也先提交首次受理及其原始上行向量，避免重试跳过阻塞的截点。
func (e Evidence) Pin(ctx context.Context, req coverage.Read) (coverage.Boundary, error) {
	var out coverage.Boundary
	now := e.Clock.Now().UTC().Truncate(time.Millisecond)
	at, ok := idgen.Timestamp(req.ReadID)
	if !ok || !validRead(&req, at, now) {
		return out, errorx.InvalidField("read_id", "时间窗口或读取身份无效")
	}
	var state string
	err := e.withTenant(ctx, req.TenantID, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if err := h.usable(now); err != nil {
			return err
		}
		if req.Start.Before(h.SourceFrom) {
			return biz.ErrCoverageIncomplete
		}
		record, err := lockRead(tx, &req, h.SourceEpoch, at, now)
		if err != nil {
			return err
		}
		out, state, err = selectCut(tx, &req, &record, h.Partitions)
		return err
	})
	if err != nil {
		return coverage.Boundary{}, err
	}
	switch state {
	case "ready":
		return out, nil
	case "gap":
		return coverage.Boundary{}, biz.ErrCoverageIncomplete
	default:
		return coverage.Boundary{}, biz.ErrIngestPending
	}
}

func lockRead(tx *gorm.DB, req *coverage.Read, epoch uuid.UUID, at, now time.Time) (readRecord, error) {
	var r readRecord
	// 初次判定须能证明所见一定是第一份截点，已有轮次仍依据其原始受理时刻和向量判定。
	earliest := now.Add(-24 * time.Hour)
	if !at.Before(earliest) && (req.Correction || !req.End.Before(earliest)) {
		const insert = `INSERT INTO rule_aggregate_read(id,tenant_id,read_id,binding_id,version_id,occurrence_id,
 window_start,window_end,correction,accepted_at,deadline,source_epoch) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT (tenant_id,read_id) DO NOTHING`
		if err := tx.Exec(insert, idgen.New(), req.TenantID, req.ReadID, req.BindingID, req.VersionID, req.OccurrenceID,
			req.Start, req.End, req.Correction, now, now.Add(24*time.Hour), epoch).Error; err != nil {
			return r, err
		}
	}
	const query = `SELECT read_id,binding_id,version_id,occurrence_id,window_start,window_end,correction,
 accepted_at,deadline,source_epoch,checkpoint_id,cut_at,uplink FROM rule_aggregate_read
 WHERE tenant_id=? AND read_id=? FOR UPDATE`
	if err := tx.Raw(query, req.TenantID, req.ReadID).Scan(&r).Error; err != nil {
		return r, err
	}
	if !now.Before(r.Deadline) || r.SourceEpoch != epoch || r.AcceptedAt.After(now.Add(2*time.Second)) {
		return r, biz.ErrCoverageIncomplete
	}
	if !r.same(req) {
		return r, errorx.InvalidField("read_id", "读取轮次已绑定其他业务参数")
	}
	return r, nil
}

func selectCut(tx *gorm.DB, req *coverage.Read, r *readRecord, partitions int) (coverage.Boundary, string, error) {
	out := coverage.Boundary{Epoch: r.SourceEpoch}
	threshold := r.WindowEnd
	if r.Correction {
		threshold = r.AcceptedAt
	}
	var selected struct {
		ID     uuid.UUID
		Uplink seqs
		CutAt  time.Time
		State  string
		Proven bool
	}
	const query = `SELECT id,cut_at,state,` + checkpointProof + ` AS proven,
 CASE WHEN array_ndims(uplink)=1 AND array_lower(uplink,1)=1 AND 0<=ALL(uplink)
 THEN uplink END AS uplink
 FROM ingest_checkpoint c WHERE source_epoch=? AND cut_at>=?
 ORDER BY cut_at LIMIT 1`
	if err := tx.Raw(query, r.SourceEpoch, threshold).Scan(&selected).Error; err != nil {
		return out, "", err
	}
	sources := len(selected.Uplink)
	if selected.ID != uuid.Nil && (!selected.Proven || sources != partitions && sources != 2*partitions) {
		return out, "gap", nil
	}
	if r.CheckpointID != uuid.Nil {
		if r.CheckpointID != selected.ID || !r.CutAt.Equal(selected.CutAt) || !slices.Equal(r.Uplink, selected.Uplink) {
			return out, "gap", nil
		}
	} else {
		if selected.ID == uuid.Nil {
			return out, "", nil
		}
		const update = `UPDATE rule_aggregate_read SET checkpoint_id=?,uplink=?::bigint[],cut_at=?,updated_at=now()
 WHERE tenant_id=? AND read_id=? AND checkpoint_id IS NULL`
		if err := one(tx.Exec(update, selected.ID, selected.Uplink, selected.CutAt,
			req.TenantID, req.ReadID)); err != nil {
			return out, "", err
		}
	}
	out.CheckpointID, out.Uplink, out.CutAt = selected.ID, selected.Uplink, selected.CutAt
	return out, selected.State, nil
}

// Prune 每次仅回收有限数量已到期的上行向量和墓碑。检查点按独立的 48 小时策略保留。
func (e Evidence) Prune(ctx context.Context, tenant uuid.UUID) error {
	now := e.Clock.Now()
	return e.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const expired = `UPDATE rule_aggregate_read SET uplink=NULL,updated_at=now() WHERE tenant_id=?
 AND id IN (SELECT id FROM rule_aggregate_read WHERE tenant_id=? AND deadline<=? AND uplink IS NOT NULL
 ORDER BY deadline
 LIMIT 100 FOR UPDATE SKIP LOCKED)`
		if err := tx.Exec(expired, tenant, tenant, now).Error; err != nil {
			return err
		}
		const tombstones = `DELETE FROM rule_aggregate_read WHERE tenant_id=? AND id IN
 (SELECT r.id FROM rule_aggregate_read r WHERE r.tenant_id=? AND r.deadline<=?
 AND NOT EXISTS (SELECT 1 FROM rule_aggregate_batch b WHERE b.tenant_id=r.tenant_id AND b.read_id=r.read_id)
 ORDER BY r.deadline LIMIT 100 FOR UPDATE OF r SKIP LOCKED)`
		return tx.Exec(tombstones, tenant, tenant, now.Add(-34*24*time.Hour)).Error
	})
}
