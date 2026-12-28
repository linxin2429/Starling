package data

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Request 按租户与方法读取幂等键。结果的可见性由上层再次核验。
func (r *Repository) Request(ctx context.Context, tenant uuid.UUID, key biz.Request) (biz.SavedRequest, error) {
	var out biz.SavedRequest
	var hash []byte
	err := r.row(ctx, tenant, func(row scanner) error {
		return row.Scan(&out.Resource, &hash, &out.ErrorReason)
	}, `SELECT resource_id,request_hash,error_reason FROM command_request
            WHERE tenant_id=? AND method=? AND request_id=?`, tenant, key.Method, key.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return biz.SavedRequest{}, nil
	}
	copy(out.Hash[:], hash)
	return out, translate(err)
}

// requestKey 是幂等键的唯一索引。
const requestKey = "uk_command_request"

// 幂等键与对应资源必须同时可见。提交结果未知时，不允许调用方重建资源。
func (r *Repository) create(ctx context.Context, k biz.Key, req biz.Request, kind, name string, fn action) error {
	err := r.submit(ctx, k.TenantID, &write{apply: func(p *db.Pipeline, _ *biz.Command) (bool, error) {
		tx := p.Writes(ctx)
		if req.ID != uuid.Nil {
			now, by := r.clock.Now(), actor(ctx)
			err := tx.Exec(`INSERT INTO command_request
                (id,tenant_id,method,request_id,request_hash,resource_id,error_reason,
                created_at,updated_at,created_by,updated_by) VALUES (?,?,?,?,?,?,'',?,?,?,?)`,
				r.ids.New(), k.TenantID, req.Method, req.ID, req.Hash[:], k.ID, now, now, by, by).Error
			if err != nil {
				return false, err
			}
		}
		return false, fn(ctx, tx)
	}})
	switch {
	case err == nil:
		return nil
	case duplicateAction(errorx.From(err).Metadata()[db.MetaConstraint]):
		return biz.ErrDuplicate
	case db.IsCommitUnknown(err):
		return biz.ErrTimeout.WithMetadata(kind, name).WithCause(err)
	default:
		return biz.ErrUnavailable.WithCause(err)
	}
}

func (r *Repository) requestFailure(ctx context.Context, tx *gorm.DB, m *biz.Change) error {
	if m.RequestFailure == "" {
		return nil
	}
	if m.Rule == nil && biz.RetryableRejection(m.RequestFailure) {
		return tx.Exec(`DELETE FROM command_request WHERE tenant_id=? AND resource_id=?`, m.TenantID, m.ID).Error
	}
	if m.Mode == biz.Sync {
		return nil
	}
	return tx.Exec(`UPDATE command_request SET error_reason=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND resource_id=?`, m.RequestFailure, r.clock.Now(), actor(ctx), m.TenantID, m.ID).Error
}
