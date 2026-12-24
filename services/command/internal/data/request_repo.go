package data

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Request 按租户与方法读取幂等键。结果的可见性由上层再次核验。
func (r *Repository) Request(ctx context.Context, tenant uuid.UUID, key biz.Request) (biz.SavedRequest, error) {
	var out biz.SavedRequest
	err := r.tenant(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var hash []byte
		err := tx.Raw(`SELECT resource_id,request_hash,error_reason FROM command_request
            WHERE tenant_id=? AND method=? AND request_id=?`, tenant, key.Method, key.ID).
			Row().Scan(&out.Resource, &hash, &out.ErrorReason)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err == nil {
			copy(out.Hash[:], hash)
		}
		return err
	}, db.ReadOnly())
	return out, err
}

// 幂等键与对应资源必须同时可见。事务函数已完成但提交失败时，不允许调用方重建资源。
func (r *Repository) create(ctx context.Context, k biz.Key, req biz.Request, kind, name string, fn action) error {
	committedUnknown := false
	err := r.tenant(ctx, k.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		if req.ID != uuid.Nil {
			now, by := r.clock.Now(), actor(ctx)
			res := tx.Exec(`INSERT INTO command_request
                (id,tenant_id,method,request_id,request_hash,resource_id,error_reason,
                created_at,updated_at,created_by,updated_by) VALUES (?,?,?,?,?,?,'',?,?,?,?)
                ON CONFLICT (tenant_id,method,request_id) DO NOTHING`,
				r.ids.New(), k.TenantID, req.Method, req.ID, req.Hash[:], k.ID, now, now, by, by)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return biz.ErrDuplicate
			}
		}
		if err := fn(ctx, tx); err != nil {
			return err
		}
		committedUnknown = true
		return nil
	}, db.WithMaxRetries(0))
	switch {
	case err == nil, errors.Is(err, biz.ErrDuplicate):
		return err
	case committedUnknown:
		return biz.ErrTimeout.WithMetadata(kind, name).WithCause(err)
	default:
		return biz.ErrUnavailable.WithCause(err)
	}
}

func (r *Repository) requestFailure(ctx context.Context, tx *gorm.DB, m *biz.Change) error {
	if m.RequestFailure == "" {
		return nil
	}
	if biz.RetryableRejection(m.RequestFailure) {
		return tx.Exec(`DELETE FROM command_request WHERE tenant_id=? AND resource_id=?`, m.TenantID, m.ID).Error
	}
	if m.Mode == biz.Sync {
		return nil
	}
	return tx.Exec(`UPDATE command_request SET error_reason=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND resource_id=?`, m.RequestFailure, r.clock.Now(), actor(ctx), m.TenantID, m.ID).Error
}
