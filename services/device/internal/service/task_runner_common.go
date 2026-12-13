package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件是两个任务执行者共用的 pkg/lro 适配（设计第 16 节 task_runner_*.go，MQ-02：消费者在 service 层）：lro.Task 与
// biz.Task 的转换、lro.StepContext 到 biz.StepOutcome 的适配，以及每步的业务 span 与审计的请求 ID（任务 ID）。

// taskTracerName 是任务步骤 span 的 instrumentation scope。
const taskTracerName = "github.com/linxin2429/Starling/services/device/internal/service"

// 任务步骤 span 的属性（OBS-41）。
const (
	attrTenantID  = attribute.Key("iot.tenant_id")
	attrTaskID    = attribute.Key("iot.task_id")
	attrTaskStep  = attribute.Key("iot.task_step")
	attrTaskPhase = attribute.Key("iot.task_phase")
)

// stepTask 把 lro 的任务转换为步骤使用的 biz.Task（步骤只读取标识、步骤号、参数、检查点、结果与创建者）。
func stepTask(t *lro.Task) *biz.Task {
	return &biz.Task{
		ID: t.ID, TenantID: t.TenantID, Kind: biz.TaskKind(t.Kind), State: biz.TaskState(t.State),
		PendingState: biz.TaskState(t.PendingState), ProgressPercent: t.ProgressPercent, Step: t.Step,
		CancelRequested: t.CancelRequested, Params: t.Params, Checkpoint: t.Checkpoint, Result: t.Result,
		CreatedBy: t.CreatedBy, CreatedAt: t.CreatedAt, StartTime: t.StartTime, EndTime: t.EndTime,
	}
}

// stepOutcome 把 lro.StepContext 适配为 biz.StepOutcome；持有当前步骤加锁后的 lro.Task，使 Finish 能在同一事务中
// 写回累计结果与进度（pkg/lro.Runner.finish 随后调用 advance -> repo.update 持久化它们）。
type stepOutcome struct {
	sc   lro.StepContext
	task *lro.Task
}

var _ biz.StepOutcome = stepOutcome{}

func (o stepOutcome) Advance(checkpoint, result []byte, progressPercent int) error {
	return o.sc.Advance(checkpoint, result, progressPercent)
}

func (o stepOutcome) Succeed(result []byte) error { return o.sc.Succeed(result) }

func (o stepOutcome) Fail(err error) error { return o.sc.Fail(err) }

func (o stepOutcome) Finish(to biz.TaskState, result []byte, progressPercent int, err error) error {
	if result != nil {
		if len(result) > lro.MaxResultBytes || !json.Valid(result) ||
			!bytes.HasPrefix(bytes.TrimLeft(result, " \t\r\n"), []byte("{")) {
			return fmt.Errorf("%w: 收尾结果不是合法 JSON 对象或超过上限 %d", lro.ErrInvalidTask, lro.MaxResultBytes)
		}
	}
	if progressPercent < 0 || progressPercent > 100 {
		return fmt.Errorf("%w: 进度 %d 不在 0～100", lro.ErrInvalidTask, progressPercent)
	}
	if err := o.sc.Finish(lro.State(to), err); err != nil {
		return err
	}
	if o.task != nil {
		if result != nil {
			o.task.Result = result
		}
		o.task.ProgressPercent = progressPercent
	}
	return nil
}

// withRequestID 把任务 ID 作为请求 ID 放入 context：步骤中写的审计记录的 request_id 取任务 ID（第 6.8 节）。
func withRequestID(ctx context.Context, taskID string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(grpcx.HeaderRequestID, taskID))
}

// taskStep 是一个事务步骤（lro.Step）：Prepare 与 Apply 分别委托给 biz 的两段，P 为 Prepare 的结果类型。
type taskStep[P any] struct {
	tracer  trace.Tracer
	prepare func(ctx context.Context, t *biz.Task) (P, error)
	apply   func(ctx context.Context, t *biz.Task, p P, out biz.StepOutcome) error
}

var _ lro.Step = taskStep[*biz.ImportParsed]{}

// Prepare 实现 lro.Step。
func (s taskStep[P]) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	ctx, span := s.start(ctx, t, "prepare")
	p, err := s.prepare(ctx, stepTask(t))
	endSpan(span, err)
	return p, err
}

// Apply 实现 lro.Step：ctx 带业务池事务，biz 的仓储直接加入（tx 不另行传递）。
func (s taskStep[P]) Apply(ctx context.Context, _ *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error {
	p, ok := prepared.(P)
	if !ok {
		return fmt.Errorf("%w: 步骤的准备结果类型 %T 不符", lro.ErrInvalidTask, prepared)
	}
	ctx, span := s.start(withRequestID(ctx, t.ID.String()), t, "apply")
	err := s.apply(ctx, stepTask(t), p, stepOutcome{sc: sc, task: t})
	endSpan(span, err)
	return err
}

// start 建立任务步骤的业务 span（device.task.<kind>.step，设计第 15 节）。
func (s taskStep[P]) start(ctx context.Context, t *lro.Task, phase string) (context.Context, trace.Span) {
	return s.tracer.Start(ctx, "device.task."+t.Kind+".step", trace.WithAttributes(
		attrTenantID.String(t.TenantID.String()), attrTaskID.String(t.ID.String()), attrTaskStep.Int64(t.Step),
		attrTaskPhase.String(phase)))
}

// endSpan 结束 span：步骤出错（按重投处理）时记录错误。
func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, errorx.ReasonOf(err))
	}
	span.End()
}
