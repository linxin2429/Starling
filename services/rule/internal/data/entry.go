package data

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func sourceID(r workflow.RunRequest) string {
	if r.SourceEventID != "" {
		return r.SourceEventID
	}
	return r.RequestID
}

// Accept 固定一次业务受理的内部 MID、实际版本和发起者授权。原始载荷只作摘要，不写入行。
func (s *Store) Accept(
	ctx context.Context,
	t catalog.Trigger,
	r workflow.RunRequest,
) (workflow.RunRequest, string, error) {
	var out workflow.RunRequest
	var execution string
	rawRequest := r
	rawRequest.InputJSON = nil
	raw, err := encode(rawRequest)
	if err != nil {
		return out, "", err
	}
	err = s.InTx(ctx, r.TenantID, func(ctx context.Context) error {
		var replay []byte
		if t.RequestID != "" {
			b, err := s.Reserve(ctx, t.Change)
			if err != nil {
				return err
			}
			replay = b
		}
		if err := s.recordIngress(ctx, t, r, raw); err != nil {
			return err
		}
		var err error
		out, execution, err = s.acceptedRequest(ctx, r, t.Digest)
		if err != nil {
			return err
		}
		if len(replay) > 0 {
			if string(replay) != out.MID {
				return catalog.ErrConflict
			}
			return nil
		}
		if t.RequestID != "" {
			return s.Finish(ctx, t.Change, r.RuleID, []byte(out.MID))
		}
		return s.Audit(ctx, t.Change, r.RuleID)
	})
	return out, execution, err
}

func (s *Store) acceptedRequest(ctx context.Context, r workflow.RunRequest,
	request [32]byte,
) (workflow.RunRequest, string, error) {
	var out workflow.RunRequest
	var row struct {
		AcceptedAt               time.Time
		InputHash, GrantSnapshot []byte
		ExecutionID              string
	}
	err := found(s.DB.Conn(ctx).Raw(`SELECT input_hash,grant_snapshot,execution_id,accepted_at FROM rule_webhook_input
   WHERE tenant_id=? AND actor_id=? AND rule_id=? AND source_event_id=?`,
		r.TenantID, r.ActorID, r.RuleID, sourceID(r)).Scan(&row))
	if err != nil {
		return out, "", err
	}
	if r.MID == "" && row.ExecutionID != "" && row.AcceptedAt.Before(s.now().Add(-inputRetention(r))) {
		return out, "", catalog.ErrMissing
	}
	if !bytes.Equal(row.InputHash, request[:]) {
		return out, "", errorx.InvalidArgument(errorx.ReasonInvalidArgument, "来源事件已用于不同内容")
	}
	if err := decode(row.GrantSnapshot, &out); err != nil {
		return out, "", err
	}
	out.InputJSON = r.InputJSON
	return out, row.ExecutionID, nil
}

func (s *Store) recordIngress(ctx context.Context, t catalog.Trigger, r workflow.RunRequest, raw []byte) error {
	owner, now := by(t.Actor), s.now()
	retention := inputRetention(r)
	q := s.DB.Conn(ctx).Exec(`INSERT INTO rule_webhook_input
  (id,tenant_id,rule_id,binding_id,version_id,actor_id,source_event_id,binding_revision,input_hash,
   grant_snapshot,accepted_at,created_at,updated_at,created_by,updated_by)
  VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  ON CONFLICT (tenant_id,actor_id,rule_id,source_event_id) DO UPDATE SET
   id=excluded.id,binding_id=excluded.binding_id,version_id=excluded.version_id,
   binding_revision=excluded.binding_revision,input_hash=excluded.input_hash,
   grant_snapshot=excluded.grant_snapshot,accepted_at=excluded.accepted_at,
   execution_id=NULL,created_at=excluded.created_at,updated_at=excluded.updated_at
  WHERE rule_webhook_input.execution_id IS NOT NULL AND rule_webhook_input.accepted_at<?`,
		r.MID, r.TenantID, r.RuleID, r.BindingID, r.VersionID, r.ActorID, sourceID(r), r.BindingRevision,
		t.Digest[:], raw, r.AcceptedAt, now, now, owner, owner, now.Add(-retention))
	return db.MapError(q.Error)
}

// Completed 在写入执行的同一事务关联入口。匹配原始入口元数据，技术重放只能重写同一引用。
func (s *Store) Completed(ctx context.Context, r workflow.RunRequest, execution string) error {
	tx, ok := s.DB.Tx(ctx)
	tenant, scoped := db.TenantFrom(ctx)
	if !ok || !scoped || tenant != r.TenantID || db.IsPlatform(ctx) {
		return catalog.ErrDenied
	}
	return changed(tx.Exec(`UPDATE rule_webhook_input SET execution_id=?,
    updated_at=?,updated_by=? WHERE tenant_id=? AND id=? AND actor_id=? AND rule_id=? AND binding_id=?
    AND version_id=? AND binding_revision=? AND source_event_id=? AND accepted_at=?
    AND (execution_id IS NULL OR execution_id=?)`,
		execution, s.now(), system, r.TenantID, r.MID, r.ActorID, r.RuleID, r.BindingID, r.VersionID,
		r.BindingRevision, sourceID(r), r.AcceptedAt, execution))
}

func inputRetention(r workflow.RunRequest) time.Duration {
	if r.SourceEventID != "" {
		return 7 * 24 * time.Hour
	}
	return 24 * time.Hour
}

// ResumeInput 在强验身份后先核对原始入口。新签名或新请求号可以复用业务号，
// 不因定义换代再解释原输入，更不会把旧事件派发给新目标。
func (s *Store) ResumeInput(ctx context.Context, t catalog.Trigger) (workflow.RunRequest, string, error) {
	var out workflow.RunRequest
	var execution string
	if t.SourceEventID == "" && t.RequestID == "" {
		return out, "", nil
	}
	r := workflow.RunRequest{
		TenantID: t.TenantID, ActorID: t.ID, RuleID: t.RuleID, RequestID: t.RequestID,
		SourceEventID: t.SourceEventID, InputJSON: t.Body,
	}
	err := s.InTx(ctx, r.TenantID, func(ctx context.Context) error {
		var err error
		out, execution, err = s.acceptedRequest(ctx, r, t.Digest)
		if errors.Is(err, catalog.ErrMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		if out.ActorID != t.ID || out.AccessKeyRef != t.AccessKey || out.AppRevision != t.AppRevision {
			return catalog.ErrDenied
		}
		if t.RequestID == "" {
			return s.Audit(ctx, t.Change, r.RuleID)
		}
		prior, err := s.Reserve(ctx, t.Change)
		if err != nil {
			return err
		}
		if len(prior) == 0 {
			return s.Finish(ctx, t.Change, r.RuleID, []byte(out.MID))
		}
		if string(prior) != out.MID {
			return catalog.ErrConflict
		}
		return nil
	})
	return out, execution, err
}
