package pg

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

type windowRow struct {
	ID, PolicyID, GenerationID                                                                     uuid.UUID
	State, Granularity, PageToken                                                                  string
	WindowStart, LeaseUntil, TargetFireAt, ComputingFireAt                                         time.Time
	CoverageRevision                                                                               []byte
	PolicyRevision, LeaseVersion, PageCount, ExpectedRows, Attempts, RepairSeq, ComputingRepairSeq int64
}

const windowFields = `id,policy_id,generation_id,state,granularity,window_start,page_token,lease_until,
 policy_revision,lease_version,page_count,expected_rows,attempts,target_fire_at,repair_seq,
 computing_fire_at,computing_repair_seq,coverage_revision`

func (r windowRow) window(p rollup.Plan) rollup.Window {
	return rollup.Window{
		ID: r.ID, GenerationID: r.GenerationID, Plan: p,
		Target: rollup.Target{
			Granularity: r.Granularity, Start: r.WindowStart.UTC(),
			FireAt: r.TargetFireAt.UTC(),
		},
		RepairSeq: r.RepairSeq, LeaseVersion: r.LeaseVersion, PageCount: r.PageCount, ExpectedRows: r.ExpectedRows,
		Attempts: r.Attempts, PageToken: r.PageToken, Proof: r.CoverageRevision, Sealed: r.State == "sealed",
	}
}

func closeGeneration(tx *gorm.DB, tenant, window, gen uuid.UUID, now time.Time) error {
	if gen == uuid.Nil {
		return nil
	}
	const q = `UPDATE rollup_batch SET state=CASE WHEN state='done' THEN state ELSE 'canceled' END,
 closed_at=?,updated_at=?,lease_until=NULL,lease_version=lease_version+1
 WHERE tenant_id=? AND window_id=? AND generation_id=? AND closed_at IS NULL`
	return tx.Exec(q, now, now, tenant, window, gen).Error
}

func leaseWindow(tx *gorm.DB, tenant uuid.UUID, row windowRow, now time.Time) (windowRow, error) {
	if row.GenerationID == uuid.Nil || row.ComputingRepairSeq != row.RepairSeq ||
		!row.ComputingFireAt.Equal(row.TargetFireAt) {
		if err := closeGeneration(tx, tenant, row.ID, row.GenerationID, now); err != nil {
			return row, err
		}
		const fresh = `UPDATE rollup_window SET generation_id=?,computing_fire_at=target_fire_at,
  computing_repair_seq=repair_seq,state='reading',page_token='',page_count=0,expected_rows=0,
  confirmed_rows=0,coverage_revision=NULL,roster_digest=NULL,roster_size=0,roster_pages=0
  WHERE tenant_id=? AND id=?`
		if err := tx.Exec(fresh, idgen.New(), tenant, row.ID).Error; err != nil {
			return row, err
		}
	}
	var current windowRow
	const q = `UPDATE rollup_window SET lease_until=?,lease_version=lease_version+1,updated_at=?
 WHERE tenant_id=? AND id=? RETURNING ` + windowFields
	result := tx.Raw(q, now.Add(90*time.Second), now, tenant, row.ID).Scan(&current)
	return current, aggregateCAS(result)
}

// ClaimWindow 短事务领取一页或一次封页确认。最新目标优先，过期旧候选先封闭再换代。
func (c *Control) ClaimWindow(ctx context.Context, tenant uuid.UUID) (rollup.Window, error) {
	var w rollup.Window
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		now := c.Clock.Now().UTC()
		s, err := lockSchedule(tx, tenant)
		if err != nil || s.State != rollup.Active || !s.DesiredEnabled {
			return err
		}
		var pol policyRow
		const choose = `SELECT ` + planFields + ` FROM rollup_policy WHERE tenant_id=? AND state='active'
   AND id=(SELECT policy_id FROM rollup_window WHERE tenant_id=? AND state IN ('pending','reading','sealed')
    AND next_attempt_at<=? AND (lease_until IS NULL OR lease_until<=?)
    ORDER BY next_attempt_at,window_start DESC,id LIMIT 1) FOR UPDATE SKIP LOCKED`
		if err = tx.Raw(choose, tenant, tenant, now, now).Scan(&pol).Error; err != nil || pol.ID == uuid.Nil {
			return err
		}
		p, err := pol.plan()
		if err != nil {
			return err
		}
		if p.Grant.TenantID != tenant || p.Revision != p.Grant.Version {
			return rollup.ErrIntegrity
		}
		const q = `SELECT ` + windowFields + ` FROM rollup_window WHERE tenant_id=? AND policy_id=? AND
 policy_revision=?
   AND state IN ('pending','reading','sealed') AND next_attempt_at<=? AND (lease_until IS NULL OR lease_until<=?)
   ORDER BY next_attempt_at,window_start DESC,id LIMIT 1 FOR UPDATE SKIP LOCKED`
		var row windowRow
		if err = tx.Raw(q, tenant, pol.ID, p.Revision, now, now).Scan(&row).Error; err != nil ||
			row.ID == uuid.Nil {
			return err
		}
		current, err := leaseWindow(tx, tenant, row, now)
		if err != nil {
			return err
		}
		w = current.window(p)
		return nil
	})
	return w, err
}

func lockWindow(tx *gorm.DB, w rollup.Window, now time.Time) (rollup.Plan, error) {
	tenant := w.Plan.Grant.TenantID
	s, err := lockSchedule(tx, tenant)
	if err != nil {
		return rollup.Plan{}, err
	}
	plan, err := lockedPolicy(tx, tenant, w.Plan.ID)
	if err != nil {
		return rollup.Plan{}, err
	}
	if s.State != rollup.Active || plan.State != rollup.Active || plan.Revision != w.Plan.Revision ||
		plan.Grant.TenantID != tenant || !slices.Equal(plan.Paths, w.Plan.Paths) {
		return rollup.Plan{}, biz.ErrIngestPending
	}
	var r windowRow
	const q = `SELECT ` + windowFields + ` FROM rollup_window WHERE tenant_id=? AND id=? FOR UPDATE`
	if err := tx.Raw(q, tenant, w.ID).Scan(&r).Error; err != nil {
		return rollup.Plan{}, err
	}
	if !r.matches(w, plan, now) {
		if scanLeaseLost(r.LeaseVersion, w.LeaseVersion, r.LeaseUntil, now) {
			return rollup.Plan{}, biz.ErrIngestPending.WithCause(ErrScanLeaseLost)
		}
		return rollup.Plan{}, biz.ErrIngestPending
	}
	return plan, nil
}

func (c *Control) validateProofs(ctx context.Context, tx *gorm.DB, w rollup.Window,
	proofs []coverage.Snapshot,
) error {
	if len(proofs) == 0 || len(proofs) != len(w.Plan.Paths) {
		return rollup.ErrIntegrity
	}
	sum := rollup.ProofDigest(proofs)
	if len(w.Proof) > 0 && !bytes.Equal(sum[:], w.Proof) {
		return biz.ErrIngestPending
	}
	for i, path := range w.Plan.Paths {
		fresh, err := c.TxCoverage(ctx, tx, w.Request(path))
		if err != nil {
			return err
		}
		if !analytics.SameProof(fresh, proofs[i]) {
			return biz.ErrIngestPending
		}
	}
	return nil
}

func (c *Control) increaseSeries(tx *gorm.DB, p rollup.Plan, total int64, now time.Time) error {
	if total <= p.SeriesCount {
		return nil
	}
	if total > 100000 {
		return biz.ErrQuotaExceeded
	}
	tenant := p.Grant.TenantID
	if _, err := c.reserve(tx, tenant, 0, total-p.SeriesCount, "system:data", now); err != nil {
		return err
	}
	return tx.Exec(`UPDATE rollup_policy SET series_count=?,updated_at=?,updated_by='system:data'
 WHERE tenant_id=? AND id=?`, total, now, tenant, p.ID).Error
}

func insertBatch(tx *gorm.DB, w rollup.Window, b rollup.Batch, now time.Time) error {
	if b.Validate() != nil || b.WindowID != w.ID || b.GenerationID != w.GenerationID ||
		b.TenantID != w.Plan.Grant.TenantID ||
		b.ProductID != w.Plan.ProductID || b.Granularity != w.Granularity || !b.Start.Equal(w.Start) ||
		b.Page != w.PageCount+1 ||
		!slices.Equal(b.Paths, w.Plan.Paths) || b.Size < 1 || b.Size > 1<<20 {
		return rollup.ErrIntegrity
	}
	const q = `INSERT INTO rollup_batch(id,tenant_id,window_id,product_id,generation_id,page_no,device_ids,
 object_digest,object_size,expected_rows,next_attempt_at,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`
	return tx.Exec(q, b.ID, b.TenantID, b.WindowID, b.ProductID, b.GenerationID, b.Page, rollup.PackIDs(b.Devices),
		b.Digest[:], b.Size, b.Rows(), now, now, now).Error
}

// CommitBatch 比较来源和租约后提交唯一对象引用，封页只表示设备枚举结束。
func (c *Control) CommitBatch(ctx context.Context, w rollup.Window, b rollup.Batch, next string,
	proofs []coverage.Snapshot,
) error {
	if w.Sealed || next != "" && (next == w.PageToken || len(b.Devices) == 0) || len(next) > 8192 {
		return rollup.ErrIntegrity
	}
	tenant := w.Plan.Grant.TenantID
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		if err := c.validateProofs(ctx, tx, w, proofs); err != nil {
			return err
		}
		now := c.Clock.Now().UTC()
		p, err := lockWindow(tx, w, now)
		if err != nil {
			return err
		}
		pages, rows := w.PageCount, w.ExpectedRows
		if len(b.Devices) > 0 {
			pages++
			rows += int64(b.Rows())
			if err := c.increaseSeries(tx, p, rows, now); err != nil {
				return err
			}
			if err := insertBatch(tx, w, b, now); err != nil {
				return err
			}
		}
		state := "reading"
		if next == "" {
			state = "sealed"
		}
		digest := rollup.ProofDigest(proofs)
		const q = `UPDATE rollup_window SET page_count=?,expected_rows=?,page_token=?,state=?,coverage_revision=?,
   lease_until=NULL,next_attempt_at=?,updated_at=? WHERE tenant_id=? AND id=? AND lease_until>?`
		return checkScanLease(tx.Exec(q, pages, rows, next, state, digest[:], now, now, tenant, w.ID, c.Clock.Now()))
	})
}

// Reject 整代失效后才能重新从首页计算。旧发布指针持续可用，连续失败超过阈值记为缺口。
func (c *Control) Reject(ctx context.Context, w rollup.Window, cause error) error {
	tenant := w.Plan.Grant.TenantID
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		now := c.Clock.Now().UTC()
		if _, err := lockWindow(tx, w, now); err != nil {
			return err
		}
		if err := closeGeneration(tx, tenant, w.ID, w.GenerationID, now); err != nil {
			return err
		}
		state := "pending"
		if rollup.Permanent(w, cause) {
			state = "gap"
		}
		reason := errorx.ReasonOf(cause)
		// 候选代损坏只说明该代不可用。换代时须重新核对原表，不能将暂存损坏
		// 写成已证实的原始数据丢失，否则依赖恢复后也无法继续。
		if reason == "" || errors.Is(cause, rollup.ErrIntegrity) {
			reason = biz.ErrUnavailable.Reason()
		}
		const q = `UPDATE rollup_window SET state=?,error_reason=?,attempts=attempts+1,next_attempt_at=?,
 updated_at=?,
  generation_id=NULL,roster_digest=NULL,lease_until=NULL WHERE tenant_id=? AND id=?`
		if err := tx.Exec(q, state, reason, now.Add(rollup.Backoff(w.Attempts)), now, tenant,
			w.ID).Error; err != nil {
			return err
		}
		const policy = `UPDATE rollup_policy SET error_reason=?,gap_count=(SELECT count(id) FROM rollup_window
  WHERE tenant_id=? AND policy_id=? AND state='gap'),updated_at=?,updated_by='system:data' WHERE tenant_id=?
 AND id=?`
		return tx.Exec(policy, reason, tenant, w.Plan.ID, now, tenant, w.Plan.ID).Error
	})
}

func (r windowRow) matches(w rollup.Window, plan rollup.Plan, now time.Time) bool {
	return r.GenerationID == w.GenerationID && r.PolicyID == plan.ID && r.PolicyRevision == plan.Revision &&
		r.RepairSeq == w.RepairSeq && r.TargetFireAt.Equal(w.FireAt) && r.LeaseVersion == w.LeaseVersion &&
		r.PageCount == w.PageCount && r.PageToken == w.PageToken && r.ExpectedRows == w.ExpectedRows &&
		r.LeaseUntil.After(now) && w.Sealed == (r.State == "sealed") && bytes.Equal(w.Proof, r.CoverageRevision)
}
