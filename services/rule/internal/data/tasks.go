package data

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

// Tasks 始终在 SQL 限制任务类别和直接发起人。托管任务不属于任何北向主体。
func (s *Store) Tasks(ctx context.Context, f catalog.Query, kind string) ([]catalog.Task, error) {
	var rows []catalog.Task
	err := s.InTx(ctx, f.TenantID, func(ctx context.Context) error {
		q := s.DB.Conn(ctx).Table("rule_task d").
			Joins("LEFT JOIN rule_release r ON r.tenant_id=d.tenant_id AND r.task_id=d.id AND r.batch_index=0").
			Where("d.kind=? AND d.created_by=?", kind, by(f.Actor))
		q, err := list(q, f, map[string]db.FilterColumn{"state": {
			Name: "d.state", Kind: db.ColText,
			Values: map[string]string{
				"STATE_QUEUED": "queued", "STATE_RUNNING": "running", "STATE_SUCCEEDED": "succeeded",
				"STATE_CANCELED": "canceled", "STATE_FAILED": "failed",
			},
		}})
		if err != nil {
			return err
		}
		return db.MapError(q.Select(`d.id,d.tenant_id,d.kind,d.state,d.created_at,d.start_time AS started_at,
   d.end_time AS ended_at,d.progress_percent AS progress,d.cancel_requested AS canceled,d.error AS status,
   r.rule_id,r.id AS release_id,r.version_id,r.effective_at,r.generation,r.failure_reason AS failure,
   (d.result->>'difference_count')::bigint AS difference_count,
   (d.result->>'result_revision')::bigint AS result_revision`).Scan(&rows).Error)
	})
	for i := range rows {
		rows[i].Creator = f.Actor.ID
		rows[i].State = strings.ToUpper(rows[i].State)
	}
	return rows, err
}

// Cancel 在同一事务判定归属和幂等、提交取消，成功提交之后才发送任务通知。
func (s *Store) Cancel(ctx context.Context, c catalog.Change, id, kind string) (catalog.Task, error) {
	var out catalog.Task
	var pending *lro.Task
	err := s.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		pending = nil
		replay, err := s.cancelResponse(ctx, c, &out)
		if replay || err != nil {
			return err
		}
		f := catalog.Query{Actor: c.Actor, ID: id, Limit: 1}
		rows, err := s.Tasks(ctx, f, kind)
		if err != nil {
			return err
		}
		if len(rows) != 1 {
			return catalog.ErrMissing
		}
		task, _, err := s.Jobs.RequestCancel(
			ctx,
			s.DB.Conn(ctx),
			uuid.MustParse(c.TenantID),
			uuid.MustParse(id),
			by(c.Actor),
		)
		if errors.Is(err, lro.ErrFinished) {
			return catalog.ErrConflict
		}
		if err != nil {
			return err
		}
		pending = task
		rows, err = s.Tasks(ctx, f, kind)
		if err != nil {
			return err
		}
		if len(rows) != 1 {
			return catalog.ErrMissing
		}
		out = rows[0]
		if c.RequestID == "" {
			return s.Audit(ctx, c, id)
		}
		raw, err := encode(out)
		if err != nil {
			return err
		}
		return s.Finish(ctx, c, id, raw)
	})
	if err == nil {
		s.Jobs.Committed(ctx, pending)
	}
	return out, err
}

func (s *Store) cancelResponse(ctx context.Context, c catalog.Change, out *catalog.Task) (bool, error) {
	if c.RequestID == "" {
		return false, nil
	}
	raw, err := s.Reserve(ctx, c)
	if err != nil || len(raw) == 0 {
		return false, err
	}
	return true, decode(raw, out)
}

// PublishStep 将纯领域发布协议适配到按步骤幂等的 LRO 事务。
type PublishStep struct{ Catalog *catalog.Catalog }

type (
	prepared struct {
		value   catalog.Prepared
		failure error
		retryAt time.Time
	}
)

// Prepare 只在事务外访问上游，永久性校验错误以失败终态提交。
func (p PublishStep) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	var args struct {
		Release string `json:"release"`
	}
	if err := decode(t.Params, &args); err != nil || args.Release == "" {
		return nil, lro.ErrInvalidTask
	}
	v, err := p.Catalog.Prepare(ctx, t.TenantID.String(), args.Release)
	if errors.Is(err, catalog.ErrRuntimeUnavailable) {
		at, expired := p.Catalog.DeferPublication(t.CreatedAt)
		return prepared{retryAt: at, failure: expired}, nil
	}
	if errorx.IsCode(err, errorx.CodeInvalidArgument) || errors.Is(err, catalog.ErrDenied) ||
		errors.Is(err, catalog.ErrMissing) {
		return prepared{failure: err}, nil
	}
	if err != nil {
		return nil, err
	}
	return prepared{value: v}, nil
}

// Apply 成功切换和最终任务结果同事务，未达到全副本确认条件时延迟下一检查点。
func (p PublishStep) Apply(ctx context.Context, _ *gorm.DB, t *lro.Task, work any, sc lro.StepContext) error {
	x, ok := work.(prepared)
	if !ok {
		return lro.ErrInvalidTask
	}
	if x.failure != nil {
		return sc.Fail(x.failure)
	}
	if !x.retryAt.IsZero() {
		return lro.AdvanceAt(sc, t.Checkpoint, nil, t.ProgressPercent, x.retryAt)
	}
	var cursor catalog.Checkpoint
	if len(t.Checkpoint) > 0 {
		if err := decode(t.Checkpoint, &cursor); err != nil {
			return lro.ErrInvalidTask
		}
	}
	step, err := p.Catalog.Apply(ctx, x.value, cursor)
	if err != nil {
		return err
	}
	if step.Done {
		raw, err := encode(step.Task)
		if err != nil {
			return err
		}
		return sc.Succeed(raw)
	}
	raw, err := encode(step.Checkpoint)
	if err != nil {
		return err
	}
	return lro.AdvanceAt(sc, raw, nil, min(95, 5+step.Cursor/500), step.RetryAt)
}
