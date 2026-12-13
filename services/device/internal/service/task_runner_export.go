package service

import (
	"fmt"

	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ExportRunner 提供导出任务的步骤（设计第 6.9 节）：step 0 固化条件并计数、分片步骤、最后一步完成分片上传。导出不注册收尾
// 步骤，取消与失败直接进入终态（终态钩子中止分片上传）。
type ExportRunner struct {
	start    lro.Step
	chunk    lro.Step
	complete lro.Step
}

// NewExportRunner 创建导出任务的步骤；tp 为追踪提供者。
func NewExportRunner(uc *biz.TaskUsecase, tp trace.TracerProvider) *ExportRunner {
	tracer := tp.Tracer(taskTracerName)
	return &ExportRunner{
		start: taskStep[*biz.ExportStart]{
			tracer: tracer, prepare: uc.PrepareExportStart, apply: uc.ApplyExportStart,
		},
		chunk: taskStep[*biz.ExportChunk]{
			tracer: tracer, prepare: uc.PrepareExportChunk, apply: uc.ApplyExportChunk,
		},
		complete: taskStep[*biz.ExportDone]{
			tracer: tracer, prepare: uc.PrepareExportComplete, apply: uc.ApplyExportComplete,
		},
	}
}

// Steps 按步骤号与检查点选择步骤（lro.RunnerOptions.Steps）：step 0 开始，检查点已读完时完成，否则上传下一个分片。
func (r *ExportRunner) Steps(t *lro.Task) (lro.Step, error) {
	if t.Step == 0 {
		return r.start, nil
	}
	cp, err := biz.ExportCheckpointOf(stepTask(t))
	if err != nil {
		return nil, fmt.Errorf("device: 导出检查点: %w", err)
	}
	if cp.Done {
		return r.complete, nil
	}
	return r.chunk, nil
}
