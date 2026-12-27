package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// Steps 将批次执行与取消收尾接入 lro。每次调用只持有当前步骤的状态。
type Steps struct {
	repo       *Repository
	uc         *dlq.Usecase
	tracer     trace.Tracer
	finalizing bool
}

// NewSteps 创建批量重放的步骤适配器。
func NewSteps(repo *Repository, uc *dlq.Usecase, tracer trace.Tracer) *Steps {
	return &Steps{repo: repo, uc: uc, tracer: tracer}
}

// Next 每个普通步骤先处理上一批，再准备下一批。
func (s *Steps) Next(_ *lro.Task) (lro.Step, error) { return s, nil }

// Finalizer 收尾步骤只负责清理已提交的消息。
func (s *Steps) Finalizer() lro.Step {
	f := *s
	f.finalizing = true
	return &f
}

// Prepare 在事务外完成 DLQ 读取、发布与清理，步骤重投从原检查点重新执行。
func (s *Steps) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	ctx, span := s.tracer.Start(ctx, "data.dlq.prepare", trace.WithAttributes(
		attribute.Int64("task.step", t.Step), attribute.Bool("task.finalizing", s.finalizing),
	))
	defer span.End()
	v, err := task(t)
	if err != nil {
		return nil, mq.Permanent(err)
	}
	if s.finalizing {
		return nil, s.uc.Finalize(ctx, v.Checkpoint)
	}
	return s.uc.Prepare(ctx, v)
}

// Apply 只在事务内提交结果、游标与下一步骤的审计。取消标记由 lro 锁行后检查。
func (s *Steps) Apply(ctx context.Context, tx *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error {
	if s.finalizing {
		return sc.Succeed(nil)
	}
	ctx, span := s.tracer.Start(ctx, "data.dlq.apply", trace.WithAttributes(attribute.Int64("task.step", t.Step)))
	defer span.End()
	p, ok := prepared.(*dlq.Prepared)
	if !ok || p == nil {
		return mq.Permanent(errors.New("data: 缺少重放准备结果"))
	}
	if p.Done {
		return sc.Succeed(nil)
	}
	v, err := task(t)
	if err != nil {
		return mq.Permanent(err)
	}
	if err := s.repo.recordBatch(ctx, tx, v, t.Step+1, p); err != nil {
		return err
	}
	cp, err := json.Marshal(p.Checkpoint)
	if err != nil {
		return fmt.Errorf("data: 编码检查点: %w", err)
	}
	result, err := json.Marshal(p.Result)
	if err != nil {
		return fmt.Errorf("data: 编码任务结果: %w", err)
	}
	return sc.Advance(cp, result, p.Progress)
}
