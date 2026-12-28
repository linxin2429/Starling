package pg

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// BatchStore 只需 writer 的固定列权限。
type BatchStore struct{ Evidence }

type writeRow struct {
	ID, TenantID, WindowID, ProductID, GenerationID          uuid.UUID
	WindowStart                                              time.Time
	Granularity                                              string
	Paths, DeviceIDs, ObjectDigest                           []byte
	PageNo, LeaseVersion, Attempts, ExpectedRows, ObjectSize int64
}

func (r writeRow) batch() (rollup.Batch, error) {
	b := rollup.Batch{
		ID: r.ID, WindowID: r.WindowID, TenantID: r.TenantID, ProductID: r.ProductID, GenerationID: r.GenerationID,
		Start: r.WindowStart.UTC(), Page: r.PageNo, Granularity: r.Granularity, Size: r.ObjectSize,
		LeaseVersion: r.LeaseVersion, Attempts: r.Attempts,
	}
	ids, err := rollup.UnpackIDs(r.DeviceIDs)
	if err != nil {
		return b, err
	}
	b.Devices = ids
	if err = json.Unmarshal(r.Paths, &b.Paths); err != nil {
		return b, rollup.ErrIntegrity
	}
	if int64(b.Rows()) != r.ExpectedRows || len(r.ObjectDigest) != 32 {
		return b, rollup.ErrIntegrity
	}
	copy(b.Digest[:], r.ObjectDigest)
	return b, b.Validate()
}

// ClaimBatch 从未关闭的当前代中领取同一不可变批次，避免旧候选和已过期写租约并发推进。
func (s BatchStore) ClaimBatch(ctx context.Context, tenant uuid.UUID) (rollup.Batch, error) {
	var out rollup.Batch
	err := s.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		now := s.Clock.Now().UTC()
		const q = `WITH chosen AS (
   SELECT b.id,w.paths,w.window_start,w.granularity FROM rollup_batch b
   JOIN rollup_window w ON w.tenant_id=b.tenant_id AND w.id=b.window_id
    AND w.generation_id=b.generation_id AND w.product_id=b.product_id
   WHERE b.tenant_id=? AND b.closed_at IS NULL AND b.state IN ('pending','writing') AND b.next_attempt_at<=?
   AND (b.lease_until IS NULL OR b.lease_until<=?) AND w.state IN ('reading','sealed')
   ORDER BY b.next_attempt_at,b.id LIMIT 1 FOR UPDATE OF b SKIP LOCKED)
  UPDATE rollup_batch b SET state='writing',lease_until=?,lease_version=b.lease_version+1,updated_at=?
  FROM chosen WHERE b.tenant_id=? AND b.id=chosen.id
  RETURNING b.id,b.tenant_id,b.window_id,b.product_id,b.generation_id,b.device_ids,b.page_no,b.expected_rows,
   b.object_digest,b.object_size,b.attempts,b.lease_version,chosen.paths,chosen.window_start,chosen.granularity`
		var row writeRow
		if err := tx.Raw(q, tenant, now, now, now.Add(90*time.Second), now,
			tenant).Scan(&row).Error; err != nil || row.ID == uuid.Nil {
			return err
		}
		var err error
		out, err = row.batch()
		if err != nil {
			out = rollup.Batch{}
			const fail = "UPDATE rollup_batch SET state='failed',lease_until=NULL WHERE tenant_id=? AND id=?"
			return tx.Exec(fail, tenant, row.ID).Error
		}
		return nil
	})
	return out, err
}

// Confirm 仅核实了完整行数的成功批次可计入本代。损坏对象立即停止，未知写结果按原批重试。
func (s BatchStore) Confirm(ctx context.Context, b rollup.Batch, cause error) error {
	return s.withTenant(ctx, b.TenantID, func(tx *gorm.DB) error {
		now := s.Clock.Now().UTC()
		state, count, attempts, next := "done", b.Rows(), b.Attempts, now
		if cause != nil {
			state, count, attempts, next = "pending", 0, b.Attempts+1, now.Add(rollup.Backoff(b.Attempts))
			if attempts >= 12 || errors.Is(cause, rollup.ErrIntegrity) {
				state = "failed"
			}
		}
		const q = `UPDATE rollup_batch SET state=?,confirmed_rows=?,attempts=?,next_attempt_at=?,lease_until=NULL,
   updated_at=?,updated_by='system:data' WHERE tenant_id=? AND id=? AND window_id=? AND generation_id=?
   AND closed_at IS NULL AND state='writing' AND lease_until>? AND lease_version=?`
		return aggregateCAS(tx.Exec(q, state, count, attempts, next, now, b.TenantID, b.ID, b.WindowID,
			b.GenerationID, now, b.LeaseVersion))
	})
}
