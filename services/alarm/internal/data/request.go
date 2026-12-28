package data

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// FindRequest 仅查询仍处在请求回放窗口内的记录。
func (r *Repository) FindRequest(ctx context.Context, c biz.Command, at time.Time) (*biz.Request, error) {
	var out biz.Request
	err := r.tx(ctx).Raw(`SELECT created_by,digest,response,sensitive FROM alarm_request
		WHERE tenant_id=? AND method=? AND request_id=? AND expires_at>?`,
		tenantID(ctx), c.Method, c.RequestID, at).Row().Scan(&out.Actor, &out.Digest, &out.Body, &out.Sensitive)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// StartRequest 利用唯一键与条件写回竞争首次处理权，过期后可重新使用请求号。
func (r *Repository) StartRequest(ctx context.Context, c biz.Command, at time.Time) (*biz.Request, error) {
	res := r.tx(ctx).Exec(`INSERT INTO alarm_request
		(id,tenant_id,method,request_id,digest,sensitive,expires_at,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,method,request_id)
		DO UPDATE SET digest=excluded.digest,sensitive=excluded.sensitive,response=NULL,
			expires_at=excluded.expires_at,created_at=excluded.created_at,updated_at=excluded.updated_at,
			created_by=excluded.created_by,updated_by=excluded.updated_by WHERE alarm_request.expires_at<=?`,
		r.id(), tenantID(ctx), c.Method, c.RequestID, c.Digest, c.Sensitive,
		at.Add(24*time.Hour), at, at, c.Actor, c.Actor, at)
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected == 1 {
		return nil, nil
	}
	old, err := r.FindRequest(ctx, c, at)
	if err == nil && old == nil {
		return nil, biz.ErrConflict
	}
	return old, err
}

// FinishRequest 在原事务内填入首次业务响应，敏感输出仅记录不可回放标志。
func (r *Repository) FinishRequest(ctx context.Context, c biz.Command, body []byte) error {
	if c.Sensitive && len(body) > 0 {
		return biz.ErrDenied
	}
	return changed(r.tx(ctx).Exec(`UPDATE alarm_request SET response=?, updated_at=?
		WHERE tenant_id=? AND method=? AND request_id=? AND digest=? AND created_by=?`,
		body, r.now(), tenantID(ctx), c.Method, c.RequestID, c.Digest, c.Actor))
}
