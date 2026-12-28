package workflow

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Retry 只重开已确定可安全重试的原失败分支。历史 gate_satisfied_at 和已提交后继不可更改。
func (s *Store) Retry(ctx context.Context, r wf.RetryRequest, approval wf.RetryApproval) (wf.ActionView, error) {
	var v wf.ActionView
	digest, err := checksum(r)
	if err != nil {
		return v, err
	}
	err = s.transaction(ctx, r.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		if err := one(tx.Raw(`SELECT id FROM rule_execution WHERE tenant_id=? AND id=? FOR UPDATE`,
			r.TenantID, r.ExecutionID).Scan(&struct{ ID string }{})); err != nil {
			return err
		}
		if found, err := retryResponse(tx, r, digest[:], &v); err != nil || found {
			return err
		}
		at := s.now()
		if !at.Before(approval.Until) {
			return errorx.FailedPrecondition("RULE_RETRY_UNSAFE", "重试授权已过期，请重新核对")
		}
		err := one(tx.Raw(`UPDATE rule_action a SET status='READY',reason='',revision=revision+1,
            retry_id=?,retryable=false,next_attempt_at=?,completed_at=NULL,lease_until=NULL,updated_at=?
            WHERE tenant_id=? AND id=? AND execution_id=? AND revision=? AND deadline_at>? AND retryable
              AND status='FAILED' AND kind IN ('SINK','NOTIFY') RETURNING `+actionColumns, r.RequestID, at, at,
			r.TenantID, r.ActionID, r.ExecutionID, r.ExpectedRevision, at).Scan(&v))
		if errorx.IsReason(err, errorx.ReasonConflict) {
			return errorx.FailedPrecondition("RULE_RETRY_UNSAFE", "动作已变更或不可重试")
		}
		if err != nil {
			return err
		}
		if err := one(tx.Exec(`UPDATE rule_execution SET revision=revision+1,status='WAITING',completed_at=NULL,
        updated_at=?
            WHERE tenant_id=? AND id=? AND deadline_at>?`, at, r.TenantID, r.ExecutionID, at)); err != nil {
			return err
		}
		response, err := encode(v)
		if err != nil {
			return err
		}
		by := "user:" + r.ActorID
		err = one(tx.Exec(`INSERT INTO rule_request(id,tenant_id,method,request_id,request_hash,response,expires_at,
            created_at,updated_at,created_by,updated_by) VALUES (?,?,'workflow.retry',?,?,?,?,?,?,?,?)`,
			s.id(), r.TenantID, r.RequestID, digest[:], response, at.Add(30*24*time.Hour), at, at, by, by))
		if err != nil {
			return err
		}
		return s.auditRetry(ctx, tx, r, approval, v)
	})
	return v, err
}

func (s *Store) auditActor(ctx context.Context, tx *gorm.DB, actor string, entry audit.Entry) error {
	caller := audit.Actor{Type: principal.TypeUser, TenantID: entry.TenantID, ID: actor}
	if p, ok := principal.From(ctx); ok {
		if p.ID != actor {
			return denied()
		}
		caller = audit.ActorFrom(p)
	}
	entry.Actor = &caller
	return s.Audit.Record(ctx, tx, entry)
}

// retryResponse 只对相同主体及相同请求返回原应答，不重做首次变更和审计。
func retryResponse(tx *gorm.DB, r wf.RetryRequest, digest []byte, out *wf.ActionView) (bool, error) {
	var prior struct{ RequestHash, Response []byte }
	q := tx.Raw(`SELECT request_hash,response FROM rule_request WHERE tenant_id=? AND method='workflow.retry'
        AND request_id=?`, r.TenantID, r.RequestID).Scan(&prior)
	if q.Error != nil || q.RowsAffected == 0 {
		return false, q.Error
	}
	if !bytes.Equal(prior.RequestHash, digest) {
		return false, corrupt()
	}
	return true, json.Unmarshal(prior.Response, out)
}
