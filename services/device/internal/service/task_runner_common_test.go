package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// 任务执行者适配的单测：按步骤号与检查点选择步骤、lro.StepContext 到 biz.StepOutcome 的转发、Apply 的请求 ID（任务 ID）
// 与准备结果的类型核对、源文件删除失败只记日志。

// recordedContext 记录步骤给出的结果（lro.StepContext 的替身）。
type recordedContext struct {
	calls []string
	to    lro.State
	err   error
}

func (c *recordedContext) Advance(json.RawMessage, json.RawMessage, int) error {
	c.calls = append(c.calls, "advance")
	return nil
}

func (c *recordedContext) Succeed(json.RawMessage) error {
	c.calls = append(c.calls, "succeed")
	return nil
}

func (c *recordedContext) Fail(err error) error {
	c.calls, c.err = append(c.calls, "fail"), err
	return nil
}

func (c *recordedContext) Finish(to lro.State, err error) error {
	c.calls, c.to, c.err = append(c.calls, "finish"), to, err
	return nil
}

// runnerEnv 是执行者适配的测试环境。
type runnerEnv struct {
	objects *mock.MockTaskObjects
	rows    *mock.MockImportRowRepo
	auditor *mock.MockAuditor
	logs    *bytes.Buffer
	uc      *biz.TaskUsecase
	imports *ImportRunner
	exports *ExportRunner
}

func newRunnerEnv(t *testing.T) *runnerEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &runnerEnv{
		objects: mock.NewMockTaskObjects(ctrl), rows: mock.NewMockImportRowRepo(ctrl), auditor: mock.NewMockAuditor(ctrl),
		logs: &bytes.Buffer{},
	}
	e.uc = biz.NewTaskUsecase(biz.TaskDeps{
		Journal: &scopeRecorder{},
		Tx:      directTx{}, Rows: e.rows, Objects: e.objects, Auditor: e.auditor, Scope: passScope{},
		Clock: clock.NewFake(convNow), IDs: &seqIDs{}, Metrics: nopMetrics{},
		Limits: biz.TaskLimits{ImportMaxRows: 10, ImportMaxBytes: 1 << 10},
	})
	tp := noop.NewTracerProvider()
	e.imports = NewImportRunner(e.uc, tp, slog.New(slog.NewJSONHandler(e.logs, nil)))
	e.exports = NewExportRunner(e.uc, tp)
	return e
}

// lroImport 返回 step 号为 step 的导入任务（lro 表示）。
func lroImport(step int64) *lro.Task {
	t := svcImportTask(biz.TaskRunning, biz.ImportResult{TotalRows: 1})
	return &lro.Task{
		TenantID: t.TenantID, ID: t.ID, Kind: string(t.Kind), State: lro.StateRunning, Step: step, Params: t.Params,
		Result: t.Result, CreatedBy: t.CreatedBy, CreatedAt: t.CreatedAt,
	}
}

func TestRunnerSteps(t *testing.T) {
	t.Parallel()
	e := newRunnerEnv(t)
	s0, err := e.imports.Steps(lroImport(0))
	require.NoError(t, err)
	s1, err := e.imports.Steps(lroImport(1))
	require.NoError(t, err)
	assert.IsType(t, taskStep[*biz.ImportParsed]{}, s0)
	assert.IsType(t, taskStep[*biz.ImportBatch]{}, s1)
	assert.IsType(t, taskStep[*biz.ImportFinal]{}, e.imports.Finalizer())

	export := func(step int64, cp string) *lro.Task {
		return &lro.Task{Kind: string(biz.TaskKindExport), Step: step, Checkpoint: json.RawMessage(cp)}
	}
	for _, tt := range []struct {
		task *lro.Task
		want lro.Step
	}{
		{export(0, ""), taskStep[*biz.ExportStart]{}},
		{export(1, `{"done":false}`), taskStep[*biz.ExportChunk]{}},
		{export(4, `{"done":true}`), taskStep[*biz.ExportDone]{}},
	} {
		s, err := e.exports.Steps(tt.task)
		require.NoError(t, err)
		assert.IsType(t, tt.want, s)
	}
	_, err = e.exports.Steps(export(2, `{`))
	require.Error(t, err, "检查点损坏按永久错误处理")
}

// TestImportRunnerSteps 覆盖导入的批次与收尾适配：首步之后的下一步与收尾删除源文件（失败只记日志）；Apply 的结果经
// stepOutcome 转发给 lro.StepContext；准备结果的类型不符返回 ErrInvalidTask。
func TestImportRunnerSteps(t *testing.T) {
	t.Parallel()
	e := newRunnerEnv(t)
	ctx := context.Background()
	e.objects.EXPECT().DeleteUpload(gomock.Any(), convTenant, svcUploadID).Return(errors.New("s3 down")).Times(2)
	e.rows.EXPECT().PendingRows(gomock.Any(), convTenant, svcTaskID, biz.ImportBatchSize).Return(nil, nil)
	batch, err := e.imports.Steps(lroImport(1))
	require.NoError(t, err)
	p, err := batch.Prepare(ctx, lroImport(1))
	require.NoError(t, err, "源文件删除失败不影响步骤")
	lt := lroImport(1)
	sc := &recordedContext{}
	require.NoError(t, batch.Apply(ctx, (*gorm.DB)(nil), lt, p, sc))
	assert.Equal(t, []string{"finish"}, sc.calls, "没有 pending 行时排入收尾")
	assert.Equal(t, lro.StateSucceeded, sc.to)
	assert.JSONEq(t, `{"totalRows":1,"createdCount":0,"failedCount":0}`, string(lt.Result))
	assert.Contains(t, e.logs.String(), "删除导入源文件失败")

	e.rows.EXPECT().Rows(gomock.Any(), convTenant, svcTaskID).Return(nil, nil)
	e.rows.EXPECT().FailPending(gomock.Any(), convTenant, svcTaskID, biz.RowReasonNotProcessed, "").Return(0, nil)
	final := e.imports.Finalizer()
	p, err = final.Prepare(ctx, lroImport(2))
	require.NoError(t, err)
	sc = &recordedContext{}
	require.NoError(t, final.Apply(ctx, nil, lroImport(2), p, sc))
	assert.Equal(t, []string{"succeed"}, sc.calls)

	err = final.Apply(ctx, nil, lroImport(2), "wrong", &recordedContext{})
	require.ErrorIs(t, err, lro.ErrInvalidTask)
}

// TestImportParseStepFails 覆盖首步：文件整体不合法时直接失败（Fail），对象存储不可用时返回错误（按重投处理）。
func TestImportParseStepFails(t *testing.T) {
	t.Parallel()
	e := newRunnerEnv(t)
	ctx := context.Background()
	parse, err := e.imports.Steps(lroImport(0))
	require.NoError(t, err)
	e.objects.EXPECT().ReadUpload(gomock.Any(), convTenant, svcUploadID, int64(1<<10)).Return([]byte("name\r\n"), nil)
	p, err := parse.Prepare(ctx, lroImport(0))
	require.NoError(t, err)
	sc := &recordedContext{}
	require.NoError(t, parse.Apply(ctx, nil, lroImport(0), p, sc))
	assert.Equal(t, []string{"fail"}, sc.calls)
	assert.Equal(t, biz.ErrDeviceImportFileInvalid.Reason(), errorx.ReasonOf(sc.err))

	e.objects.EXPECT().ReadUpload(gomock.Any(), convTenant, svcUploadID, int64(1<<10)).Return(nil, biz.ErrUnavailable)
	_, err = parse.Prepare(ctx, lroImport(0))
	require.Error(t, err)
}

// TestStepRequestID 覆盖 Apply 的请求 ID：步骤中写的审计以任务 ID 为 request_id（第 6.8 节）。
func TestStepRequestID(t *testing.T) {
	t.Parallel()
	var got string
	s := taskStep[int]{
		tracer:  noop.NewTracerProvider().Tracer("t"),
		prepare: func(context.Context, *biz.Task) (int, error) { return 1, nil },
		apply: func(ctx context.Context, _ *biz.Task, _ int, out biz.StepOutcome) error {
			got = grpcx.RequestID(ctx)
			return out.Fail(biz.ErrUnavailable)
		},
	}
	sc := &recordedContext{}
	require.NoError(t, s.Apply(context.Background(), nil, lroImport(1), 1, sc))
	assert.Equal(t, svcTaskID.String(), got)
	assert.Equal(t, []string{"fail"}, sc.calls)
	lt := lroImport(1)
	out := stepOutcome{sc: sc, task: lt}
	require.NoError(t, out.Advance(nil, nil, 1))
	require.NoError(t, out.Succeed(nil))
	require.NoError(t, out.Finish(biz.TaskSucceeded, []byte(`{"totalRows":3,"createdCount":3,"failedCount":0}`), 99, nil))
	assert.JSONEq(t, `{"totalRows":3,"createdCount":3,"failedCount":0}`, string(lt.Result))
	assert.Equal(t, 99, lt.ProgressPercent)
	require.ErrorIs(t, out.Finish(biz.TaskSucceeded, []byte(`[]`), 99, nil), lro.ErrInvalidTask)
	require.ErrorIs(t, out.Finish(biz.TaskSucceeded, []byte(`{}`), 101, nil), lro.ErrInvalidTask)
	assert.Equal(t, []string{"fail", "advance", "succeed", "finish"}, sc.calls)
}
