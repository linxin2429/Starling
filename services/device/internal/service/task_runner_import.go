package service

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ImportRunner 提供导入任务的步骤（设计第 6.8 节）：step 0 解析与暂存、之后每步至多 500 行建设备、收尾步骤写明细文件。
// 源文件在首步提交之后的下一步（step 1 或收尾）的 Prepare 中删除，失败只记录日志，由 iot-exports 生命周期兜底。
type ImportRunner struct {
	uc     *biz.TaskUsecase
	logger *slog.Logger
	parse  lro.Step
	batch  lro.Step
	final  lro.Step
}

// NewImportRunner 创建导入任务的步骤；tp 为追踪提供者，logger 记录源文件删除失败。
func NewImportRunner(uc *biz.TaskUsecase, tp trace.TracerProvider, logger *slog.Logger) *ImportRunner {
	tracer := tp.Tracer(taskTracerName)
	r := &ImportRunner{uc: uc, logger: logger}
	r.parse = taskStep[*biz.ImportParsed]{tracer: tracer, prepare: uc.PrepareImportParse, apply: uc.ApplyImportParse}
	r.batch = taskStep[*biz.ImportBatch]{
		tracer: tracer,
		prepare: func(ctx context.Context, t *biz.Task) (*biz.ImportBatch, error) {
			if t.Step == 1 {
				r.deleteSource(ctx, t)
			}
			return uc.PrepareImportBatch(ctx, t)
		},
		apply: uc.ApplyImportBatch,
	}
	r.final = taskStep[*biz.ImportFinal]{
		tracer: tracer,
		prepare: func(ctx context.Context, t *biz.Task) (*biz.ImportFinal, error) {
			r.deleteSource(ctx, t)
			return uc.PrepareImportFinal(ctx, t)
		},
		apply: uc.ApplyImportFinal,
	}
	return r
}

// Steps 按步骤号选择普通步骤（lro.RunnerOptions.Steps）。
func (r *ImportRunner) Steps(t *lro.Task) (lro.Step, error) {
	if t.Step == 0 {
		return r.parse, nil
	}
	return r.batch, nil
}

// Finalizer 返回收尾步骤（lro.RunnerOptions.Finalizer）。
func (r *ImportRunner) Finalizer() lro.Step { return r.final }

// deleteSource 删除源文件（幂等）；失败只记录 WARN（iot_oss_requests_total 计数，生命周期兜底）。
func (r *ImportRunner) deleteSource(ctx context.Context, t *biz.Task) {
	if err := r.uc.DeleteImportSource(ctx, t); err != nil {
		r.logger.WarnContext(ctx, "删除导入源文件失败，由对象存储生命周期删除", "task_id", t.ID.String(),
			log.KeyTenantID, t.TenantID.String(), log.Err(err))
	}
}
