package pg

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
)

// AggregateLedger 只保存物理计划、游标和对象摘要。所有领取及推进操作使用主库 RLS 短事务。
type AggregateLedger struct{ Evidence Evidence }

type aggregateRow struct {
	ID, RequestID, StageID                       uuid.UUID
	PartNumber, LeaseVersion                     int64
	StageDigest, ProofDigest, DeviceDigest, Plan []byte
	LeaseUntil                                   time.Time
}

func aggregateCAS(result *gorm.DB) error {
	if result.Error != nil {
		if e, ok := errors.AsType[*pgconn.PgError](result.Error); ok && e.Code == "23505" &&
			e.ConstraintName == "uk_rule_aggregate_batch_split" {
			return biz.ErrIngestPending
		}
		return result.Error
	}
	if result.RowsAffected != 1 {
		return biz.ErrIngestPending
	}
	return nil
}

func batchLocked(tx *gorm.DB, id *ruleagg.Identity, now time.Time) (ruleagg.Lease, error) {
	const insert = `INSERT INTO rule_aggregate_batch(id,tenant_id,read_id,request_id,params_digest,
 device_digest,proof_digest,created_at,updated_at)
 VALUES (?,?,?,NULLIF(?::uuid,?::uuid),?,?,?,?,?) ON CONFLICT DO NOTHING`
	tenant := id.Request.TenantID
	if err := tx.Exec(insert, idgen.New(), tenant, id.ReadID, id.RequestID, uuid.Nil, id.ParamsDigest[:],
		id.DeviceDigest[:],
		id.ProofDigest[:], now, now).Error; err != nil {
		return ruleagg.Lease{}, err
	}
	const lock = `SELECT id,request_id,stage_id,stage_digest,part_number,proof_digest,device_digest,plan,
 lease_version,lease_until FROM rule_aggregate_batch
 WHERE tenant_id=? AND read_id=? AND params_digest=? FOR UPDATE`
	var row aggregateRow
	if err := tx.Raw(lock, tenant, id.ReadID, id.ParamsDigest[:]).Scan(&row).Error; err != nil {
		return ruleagg.Lease{}, err
	}
	if row.ID == uuid.Nil || row.RequestID != id.RequestID || !bytes.Equal(row.DeviceDigest, id.DeviceDigest[:]) {
		return ruleagg.Lease{}, errorx.InvalidField("request_id", "已有请求的聚合参数不一致")
	}
	if row.LeaseUntil.After(now) {
		return ruleagg.Lease{}, biz.ErrIngestPending
	}
	l := ruleagg.Lease{Identity: *id, ID: row.ID, Version: row.LeaseVersion + 1, Part: row.PartNumber}
	if row.StageID != uuid.Nil {
		l.Ref = ruleagg.Ref{TenantID: tenant, ReadID: id.ReadID, AttemptID: row.StageID}
		copy(l.Ref.Digest[:], row.StageDigest)
	}
	if row.StageID != uuid.Nil && bytes.Equal(row.ProofDigest, id.ProofDigest[:]) {
		if err := json.Unmarshal(row.Plan, &l.Plan); err != nil {
			return ruleagg.Lease{}, biz.ErrUnavailable.WithCause(err)
		}
	}
	return l, nil
}

func (a AggregateLedger) verify(ctx context.Context, tx *gorm.DB, id *ruleagg.Identity) error {
	current, err := a.Evidence.TxCoverage(ctx, tx, id.Request)
	if err != nil {
		return err
	}
	if !analytics.SameProof(id.Proof, current) {
		return biz.ErrIngestPending
	}
	return nil
}

func unlockExpired(tx *gorm.DB, tenant uuid.UUID, now time.Time) error {
	return tx.Exec(`UPDATE rule_aggregate_batch SET split_active=false,lease_until=NULL
 WHERE tenant_id=? AND split_active AND lease_until<=?`, tenant, now).Error
}

// Acquire 对同轮同摘要批次领取 6 秒租约。请求号已用于另一组参数时整批拒绝。
func (a AggregateLedger) Acquire(ctx context.Context, id *ruleagg.Identity) (ruleagg.Lease, error) {
	var lease ruleagg.Lease
	tenant := id.Request.TenantID
	err := a.Evidence.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		if err := a.verify(ctx, tx, id); err != nil {
			return err
		}
		now := a.Evidence.Clock.Now()
		if err := unlockExpired(tx, tenant, now); err != nil {
			return err
		}
		var err error
		lease, err = batchLocked(tx, id, now)
		if err != nil {
			return err
		}
		const claim = `UPDATE rule_aggregate_batch SET lease_until=?,lease_version=?,split_active=?,updated_at=?
 WHERE tenant_id=? AND id=? AND lease_version=? AND (lease_until IS NULL OR lease_until<=?)`
		return aggregateCAS(tx.Exec(claim, now.Add(6*time.Second), lease.Version, lease.Plan.Large, now,
			tenant, lease.ID, lease.Version-1, now))
	})
	return lease, err
}

func planBytes(plan *ruleagg.Plan) ([]byte, error) {
	data, err := json.Marshal(plan)
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	if len(data) > 32<<10 {
		return nil, biz.ErrQueryPointsExceeded
	}
	return data, nil
}

// Prepare 先提交分组和物理计数，才允许读取第一条原始候选。
func (a AggregateLedger) Prepare(ctx context.Context, l *ruleagg.Lease) error {
	data, err := planBytes(&l.Plan)
	if err != nil {
		return err
	}
	tenant := l.Request.TenantID
	return a.Evidence.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		if err := a.verify(ctx, tx, &l.Identity); err != nil {
			return err
		}
		now := a.Evidence.Clock.Now()
		if l.Plan.Large {
			if err := unlockExpired(tx, tenant, now); err != nil {
				return err
			}
		}
		const prepare = `UPDATE rule_aggregate_batch SET plan=?::jsonb,proof_digest=?,split_active=?,
 stage_id=NULL,stage_digest=NULL,completed_at=NULL,updated_at=?
 WHERE tenant_id=? AND id=? AND lease_version=? AND part_number=? AND lease_until>?`
		return aggregateCAS(tx.Exec(prepare, string(data), l.ProofDigest[:], l.Plan.Large, now,
			tenant, l.ID, l.Version, l.Part, now))
	})
}

// Save 绑定原覆盖、原租约和原片号，提交成功后旧持有者及临时对象引用立即失效。
func (a AggregateLedger) Save(ctx context.Context, l *ruleagg.Lease, ref ruleagg.Ref, complete bool) error {
	tenant := l.Request.TenantID
	return a.Evidence.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		if err := a.verify(ctx, tx, &l.Identity); err != nil {
			return err
		}
		now := a.Evidence.Clock.Now()
		const where = ` WHERE tenant_id=? AND id=? AND lease_version=? AND part_number=?
 AND lease_until>? AND proof_digest=?`
		if complete {
			const done = `UPDATE rule_aggregate_batch SET plan=NULL,stage_id=NULL,stage_digest=NULL,
 lease_until=NULL,split_active=false,part_number=0,completed_at=?,updated_at=?`
			return aggregateCAS(tx.Exec(done+where, now, now, tenant, l.ID, l.Version, l.Part, now, l.ProofDigest[:]))
		}
		if ref.TenantID != tenant || ref.ReadID != l.ReadID || ref.AttemptID.Version() != 7 || l.Plan.Part <= l.Part {
			return biz.ErrIngestPending
		}
		data, err := planBytes(&l.Plan)
		if err != nil {
			return err
		}
		const advance = `UPDATE rule_aggregate_batch SET plan=?::jsonb,stage_id=?,stage_digest=?,
 part_number=?,lease_until=NULL,split_active=false,updated_at=?`
		return aggregateCAS(tx.Exec(advance+where, string(data), ref.AttemptID, ref.Digest[:], l.Plan.Part, now,
			tenant, l.ID, l.Version, l.Part, now, l.ProofDigest[:]))
	})
}
