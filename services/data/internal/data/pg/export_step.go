package pg

import (
	"context"
	"encoding/json/v2"
	"errors"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
)

// Next 只选择已登记的导出任务，不提供额外的取消收尾步骤。
func (e *Exports) Next(t *lro.Task) (lro.Step, error) {
	if t.Kind != export.Kind {
		return nil, lro.ErrInvalidTask
	}
	return e, nil
}

type preparedExport struct {
	outcome export.Outcome
	failure error
}

func exportFailure(err error) (any, error) {
	if errors.Is(err, export.ErrCheckpoint) {
		return nil, mq.Permanent(biz.ErrExportFileUnavailable)
	}
	cause := errorx.From(err)
	if cause.Reason() == errorx.ReasonRateLimited {
		return nil, biz.ErrRateLimited
	}
	switch cause.Code() {
	case errorx.CodePermissionDenied, errorx.CodeInvalidArgument, errorx.CodeFailedPrecondition,
		errorx.CodeResourceExhausted, errorx.CodeOutOfRange, errorx.CodeNotFound:
		return preparedExport{failure: cause}, nil
	default:
		return nil, biz.ErrUnavailable.WithCause(err)
	}
}

// Prepare 每次重新读取不可变快照并调用授权服务。确定性业务失败由 Apply 提交终态。
func (e *Exports) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	ctx, span := otel.Tracer("data.export").Start(ctx, "data.export.prepare",
		trace.WithAttributes(attribute.Int64("task.step", t.Step)))
	defer span.End()
	task, err := publicTask(t)
	if err != nil {
		return nil, mq.Permanent(err)
	}
	outcome, err := e.Service.Prepare(ctx, export.Work{
		File:    export.File{Tenant: t.TenantID, Task: t.ID, Format: task.Format},
		Creator: t.CreatedBy, Created: t.CreatedAt, Checkpoint: t.Checkpoint, Progress: t.ProgressPercent,
		First: t.Step == 0, Retry: t.Attempt > 1,
	})
	if err != nil {
		return exportFailure(err)
	}
	return preparedExport{outcome: outcome}, nil
}

// Apply 锁行和取消判定已由 Runner 完成。事务内只检查本地租约，不做网络调用。
func (e *Exports) Apply(ctx context.Context, _ *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error {
	_, span := otel.Tracer("data.export").Start(ctx, "data.export.apply",
		trace.WithAttributes(attribute.Int64("task.step", t.Step)))
	defer span.End()
	p, ok := prepared.(preparedExport)
	if !ok {
		return lro.ErrInvalidTask
	}
	if p.failure != nil {
		return sc.Fail(p.failure)
	}
	if !e.Service.Admitted(t.TenantID) {
		return sc.Fail(biz.ErrPermissionDenied)
	}
	if p.outcome.Lease == nil || !p.outcome.Lease() {
		return biz.ErrUnavailable
	}
	if p.outcome.Result == nil {
		return sc.Advance(p.outcome.Checkpoint, nil, p.outcome.Progress)
	}
	result, err := json.Marshal(p.outcome.Result)
	if err != nil {
		return lro.ErrInvalidTask
	}
	return sc.Succeed(result)
}
