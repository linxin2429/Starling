package server

import (
	"fmt"
	"time"

	"go.opentelemetry.io/otel"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/data/migrations"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// 任务列表的页大小（第 9.3 节：默认 20，上限 100）。
const (
	taskPageSize    = 20
	taskMaxPageSize = 100
)

// taskCleanupKey 是任务清理组件的 leader 租约键（第 8.3 节）。
const taskCleanupKey = "task-cleanup." + data.ServiceName

// 任务步骤 durable 的参数（第 10 节）：MaxDeliver 8、AckWait 60s、HandlerTimeout 45s；全部副本合计在途 2 步
// （MaxAckPending ≥ 2 副本 × 每副本并发 1 × BatchSize 1）。
const (
	taskMaxDeliver     = 8
	taskAckWait        = 60 * time.Second
	taskHandlerTimeout = 45 * time.Second
	taskMaxAckPending  = 2
)

// taskOptions 是任务装配中可替换的参数（集成测试以更小的投递次数与 S3 截止时间验证失败路径）。
type taskOptions struct {
	maxDeliver                  int
	s3ReadBudget, s3WriteBudget time.Duration
}

// defaultTaskOptions 返回生产使用的参数。
func defaultTaskOptions() taskOptions {
	return taskOptions{
		maxDeliver: taskMaxDeliver, s3ReadBudget: biz.DefaultS3ReadBudget,
		s3WriteBudget: biz.DefaultS3WriteBudget,
	}
}

// registerTask 装配导入导出任务服务 DeviceImportTaskService 与 DeviceExportTaskService（设计第 6.8～6.10 节），并返回两个
// 任务执行者（durable device-task-import、device-task-export）与任务清理组件（leader task-cleanup.device）。
func registerTask(w *wireCtx) ([]app.Component, error) {
	t, err := newTasks(w, defaultTaskOptions())
	if err != nil {
		return nil, err
	}
	devicev1.RegisterDeviceImportTaskServiceServer(w.grpc.GRPC(), t.importSvc)
	devicev1.RegisterDeviceExportTaskServiceServer(w.grpc.GRPC(), t.exportSvc)
	return t.components, nil
}

// tasks 是任务装配的结果。
type tasks struct {
	uc         *biz.TaskUsecase
	store      *lro.Store
	importSvc  *service.DeviceImportTaskService
	exportSvc  *service.DeviceExportTaskService
	components []app.Component
}

// newTasks 装配任务用例、lro.Store（终态钩子）、两个服务、两个执行者与清理组件；业务池同时承载步骤事务（lro.NewTransactor
// 与仓储绑定同一个池），平台池只用于清理的只读列出。
func newTasks(w *wireCtx, o taskOptions) (*tasks, error) {
	cfg := w.cfg
	pager, err := pagination.NewPager(cfg.Pagination.Key, cfg.Pagination.PreviousKey,
		pagination.WithPageSizeLimits(taskPageSize, taskMaxPageSize))
	if err != nil {
		return nil, fmt.Errorf("device: %w", err)
	}
	deviceMetrics, err := data.NewDeviceMetrics(w.app.Metrics(), w.metrics)
	if err != nil {
		return nil, err
	}
	taskMetrics, err := data.NewTaskMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	secrets, err := data.NewDeviceSecrets(w.envelope)
	if err != nil {
		return nil, err
	}
	usage := data.NewUsageRepo(w.data, w.metrics)
	objects := data.NewTaskObjects(w.objects)
	hooks := data.NewTaskHooks(w.data, usage, objects, taskMetrics, deviceMetrics)
	store, err := lro.NewStore(migrations.TaskTable, w.writer, lro.StoreOptions{
		Service: data.ServiceName, OnTerminal: hooks.OnTerminal, AfterTerminal: hooks.AfterTerminal, Clock: w.clock,
		IDs: w.ids, Metrics: lro.NewMetrics(w.app.Metrics()), Logger: w.app.Logger(),
		Publisher: w.publisher, Collections: map[string]string{
			string(biz.TaskKindImport): biz.ImportTaskCollection, string(biz.TaskKindExport): biz.ExportTaskCollection,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建任务存储: %w", err)
	}
	// 产品（含节点类型）、部门与 DSL 规则与建设备相同：只使用 DeviceUsecase 的这几项规则，因此只注入它们的依赖。
	rules := biz.NewDeviceUsecase(biz.DeviceDeps{Products: w.products, Scope: w.scope, Metrics: deviceMetrics})
	uc := biz.NewTaskUsecase(biz.TaskDeps{
		Journal: w.journal,
		Tx:      w.tx, Tasks: data.NewTaskStore(w.data, store), Usage: usage, DeviceUsage: usage,
		Rows: data.NewImportRowRepo(w.data), Savepoints: data.NewSavepoints(w.data), Objects: objects,
		Exports: data.NewExportQueryRepo(w.data), FilterRefs: data.NewFilterRefRepo(w.data),
		Devices: data.NewDeviceRepo(w.data), ProductStates: data.NewProductStateRepo(w.data), Secrets: secrets,
		Events: w.events, Auditor: w.auditor, Scope: w.scope, Clock: w.clock, IDs: w.ids, BatchLimiter: w.batch,
		Metrics: deviceMetrics, Rules: rules,
		Limits: biz.TaskLimits{
			ActiveTasks: cfg.Quota.ActiveTasksPerTenant, UploadsPerDay: cfg.Quota.ImportUploadsPerTenantPerDay,
			ExportsPerDay: cfg.Quota.ExportTasksPerTenantPerDay, ImportMaxRows: cfg.Import.MaxRows,
			ImportMaxBytes: cfg.Import.MaxBytes, ExportMaxRows: cfg.Export.MaxRows,
			DevicesPerTenant: cfg.Quota.DevicesPerTenant, URLTTL: cfg.Task.URLTTL, S3ReadBudget: o.s3ReadBudget,
			S3WriteBudget: o.s3WriteBudget,
		},
	})
	service.RegisterTaskAudit(w.auditCodec, uc.FileExpiry)
	out := &tasks{
		uc: uc, store: store,
		importSvc: service.NewDeviceImportTaskService(uc, pager, w.authorizer),
		exportSvc: service.NewDeviceExportTaskService(uc, pager, w.authorizer),
	}
	if out.components, err = taskComponents(w, uc, store, o); err != nil {
		return nil, err
	}
	return out, nil
}

// taskConsumer 返回任务步骤 durable 的配置（durable 名、stream 与过滤 subject 由 lro 按种类确定）。
func taskConsumer(concurrency, maxDeliver int) mq.ConsumerSpec {
	return mq.ConsumerSpec{
		MaxDeliver: maxDeliver, AckWait: taskAckWait, HandlerTimeout: taskHandlerTimeout,
		MaxAckPending: taskMaxAckPending, BatchSize: 1, Concurrency: concurrency,
	}
}

// taskComponents 创建两个任务执行者与任务清理组件。
func taskComponents(w *wireCtx, uc *biz.TaskUsecase, store *lro.Store, o taskOptions) ([]app.Component, error) {
	tx := lro.NewTransactor(w.data.DB())
	tp := otel.GetTracerProvider()
	importSteps := service.NewImportRunner(uc, tp, w.app.Logger())
	importer, err := lro.NewRunner(w.mq, store, tx, lro.RunnerOptions{
		Kind: string(biz.TaskKindImport), Steps: importSteps.Steps, Finalizer: importSteps.Finalizer(),
		Consumer: taskConsumer(conf.TaskImportConcurrency, o.maxDeliver),
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建导入任务执行者: %w", err)
	}
	exporter, err := lro.NewRunner(w.mq, store, tx, lro.RunnerOptions{
		Kind: string(biz.TaskKindExport), Steps: service.NewExportRunner(uc, tp).Steps,
		Consumer: taskConsumer(conf.TaskExportConcurrency, o.maxDeliver),
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建导出任务执行者: %w", err)
	}
	elector, err := w.elector(taskCleanupKey)
	if err != nil {
		return nil, err
	}
	cleaner, err := lro.NewCleaner(store, lro.NewPlatformLister(w.platform), tx, lro.CleanerOptions{
		Retention: w.cfg.Task.Retention, StuckAfter: w.cfg.Task.StuckAfter, Elector: elector, Audit: uc.AuditCleanup,
		Logger: w.app.Logger(),
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建任务清理组件: %w", err)
	}
	return []app.Component{importer, exporter, cleaner}, nil
}
