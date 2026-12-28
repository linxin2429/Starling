package subscription

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Result 只承认核齐两份证据后的成功。尚未核实的发布回执不表示客户已收到或已确认。
func (s *Store) Result(ctx context.Context, tenantID, actionID string) (wf.Result, error) {
	var out wf.Result
	err := s.tx(ctx, tenantID, false, func(_ context.Context, tx *gorm.DB) error {
		var r struct {
			ID, State, Reason       string
			Revision                int64
			AcceptedAt, CompletedAt time.Time
		}
		q := tx.Raw(`SELECT id,state,reason,revision,accepted_at,completed_at FROM rule_sub_dispatch
            WHERE tenant_id=? AND action_id=?`, tenantID, actionID).Scan(&r)
		if q.Error != nil || q.RowsAffected == 0 {
			return db.MapError(q.Error)
		}
		if r.State == "INDEXING" {
			r.State = "WAITING"
		}
		out = wf.Result{
			Revision: r.Revision, DownstreamID: r.ID, Status: r.State, Reason: r.Reason,
			AcceptedAt: r.AcceptedAt.UTC(), CompletedAt: r.CompletedAt.UTC(),
		}
		return nil
	})
	if err != nil {
		return wf.Result{}, err
	}
	return out, nil
}

// Retry 禁止在原始消息缺失或动作终结后重新产生新的 SUB 原文。
func (s *Store) Retry(context.Context, string, string, string) error {
	return biz.ErrDisabled.WithMessage("订阅动作不可重放")
}
