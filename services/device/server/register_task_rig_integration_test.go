//go:build integration

package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// 本文件是需要控制步骤节奏的任务集成测试：不经 registers 启动执行者，而是在公共装配（infra、wireCtx、outbox relay）之上以
// newTasks 装配任务用例与 lro.Store，再由测试构造执行者并在步骤之间插入闸门、注入失败或停止重启执行者，覆盖第 19 节 T5 行
// 的取消、收尾中取消、墓碑、杀掉执行者、分片续传与固化条件、失败或取消后中止分片上传、S3 慢响应等验收。各用例使用独立的
// 库与 leader bucket；同一时间只有一个 device 实例消费任务 durable（用例按顺序运行）。

// taskRig 是任务执行的测试装配。
type taskRig struct {
	w       *wireCtx
	tasks   *tasks
	admin   *pgx.Conn
	opts    taskOptions
	tenant  uuid.UUID
	product uuid.UUID
	user    *principal.Principal
}

func newTaskRig(t *testing.T, o taskOptions, mutate ...func(c *conf.Config)) *taskRig {
	t.Helper()
	d := testutil.NewDB(t, pg, clock.Real())
	cfg, pub := testConfig(t, d.Database, testutil.NewSigner(t, "apigw", []string{"user"}, "iot-internal"))
	_, iamAddr, product, productAddr := startFakes(t, pub)
	cfg.IAM.Target, cfg.Product.Target = iamAddr, productAddr
	for _, m := range mutate {
		m(cfg)
	}
	ctx := context.Background()
	a, err := app.New(ctx, cfg.App)
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	in, err := openInfra(ctx, a, cfg)
	require.NoError(t, err)
	w, err := newWireCtx(ctx, a, cfg, in)
	require.NoError(t, err)
	require.NoError(t, w.newGRPC())
	comps, err := components(w)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, c := range comps {
		wg.Go(func() { _ = c.Run(runCtx) })
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	service.RegisterDeviceAudit(w.auditCodec) // 导入建设备的审计值（生产由 registerDevice 注册）
	tk, err := newTasks(w, o)
	require.NoError(t, err)
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, d.Database.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	r := &taskRig{w: w, tasks: tk, admin: admin, opts: o, tenant: idgen.New(), product: idgen.New()}
	product.put(&productv1.ProductConfig{
		TenantId: r.tenant.String(), ProductId: r.product.String(), ProductKey: "a1B2c3D4e5F",
		NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Revision: 1,
	})
	r.user = &principal.Principal{
		Type: principal.TypeUser, ID: idgen.New().String(), TenantID: r.tenant.String(), Roles: []string{"device_admin"},
		DataScope: principal.ScopeAll,
	}
	return r
}

// ctx 返回以 rig 用户为调用主体的 context（直接调用用例，鉴权在 service 层，不在本测试范围）。
func (r *taskRig) ctx(t *testing.T) context.Context {
	return principal.WithPrincipal(t.Context(), r.user)
}

// stepHook 在步骤中插入测试动作：before 在 Prepare 之前执行（可阻塞，返回错误即本次投递失败），afterApply 在 Apply 成功之后
// 执行（返回错误使事务回滚，模拟提交前崩溃）。final 表示收尾步骤。
type stepHook struct {
	before     func(ctx context.Context, t *lro.Task, final bool) error
	afterApply func(t *lro.Task, final bool) error
}

// hookedStep 是插入了 stepHook 的步骤。
type hookedStep struct {
	inner lro.Step
	hook  *stepHook
	final bool
}

func (s hookedStep) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	if s.hook != nil && s.hook.before != nil {
		if err := s.hook.before(ctx, t, s.final); err != nil {
			return nil, err
		}
	}
	return s.inner.Prepare(ctx, t)
}

func (s hookedStep) Apply(ctx context.Context, tx *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error {
	err := s.inner.Apply(ctx, tx, t, prepared, sc)
	if err == nil && s.hook != nil && s.hook.afterApply != nil {
		err = s.hook.afterApply(t, s.final)
	}
	return err
}

// run 启动 kind 的执行者（durable 与生产相同），返回停止函数（等待在途步骤处理完）。
func (r *taskRig) run(t *testing.T, kind biz.TaskKind, hook *stepHook) func() {
	t.Helper()
	tp := noop.NewTracerProvider()
	opts := lro.RunnerOptions{Kind: string(kind), Consumer: taskConsumer(1, r.opts.maxDeliver)}
	var steps func(*lro.Task) (lro.Step, error)
	if kind == biz.TaskKindImport {
		ir := service.NewImportRunner(r.tasks.uc, tp, slog.Default())
		steps = ir.Steps
		opts.Finalizer = hookedStep{inner: ir.Finalizer(), hook: hook, final: true}
	} else {
		steps = service.NewExportRunner(r.tasks.uc, tp).Steps
	}
	opts.Steps = func(lt *lro.Task) (lro.Step, error) {
		s, err := steps(lt)
		return hookedStep{inner: s, hook: hook}, err
	}
	runner, err := lro.NewRunner(r.w.mq, r.tasks.store, lro.NewTransactor(r.w.data.DB()), opts)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	stop := sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

// taskRow 是超级用户读取的任务行。
type taskRow struct {
	State, Pending       string
	ProgressPercent      int
	Step                 int64
	CancelRequested      bool
	Result, Checkpoint   string
	Error                *string
	ActiveTasks, Staging int
}

func (r *taskRig) row(t *testing.T, id uuid.UUID) taskRow {
	t.Helper()
	var tr taskRow
	require.NoError(t, r.admin.QueryRow(t.Context(), `SELECT state, COALESCE(pending_state, ''), progress_percent, step,
cancel_requested, result::text, checkpoint::text, error::text,
(SELECT COALESCE(max(active_task_count), 0) FROM device_tenant_usage WHERE tenant_id = t.tenant_id),
(SELECT count(*) FROM device_import_row WHERE task_id = t.id) FROM device_task t WHERE id = $1`, id).
		Scan(&tr.State, &tr.Pending, &tr.ProgressPercent, &tr.Step, &tr.CancelRequested, &tr.Result, &tr.Checkpoint,
			&tr.Error, &tr.ActiveTasks, &tr.Staging))
	return tr
}

// waitRow 等待任务行满足 cond。
func (r *taskRig) waitRow(t *testing.T, id uuid.UUID, msg string, cond func(taskRow) bool) taskRow {
	t.Helper()
	var tr taskRow
	require.Eventually(t, func() bool {
		tr = r.row(t, id)
		return cond(tr) || terminal(tr)
	}, 2*time.Minute, 20*time.Millisecond, msg)
	if !cond(tr) {
		reason := ""
		if tr.Error != nil {
			_, reason, _ = rowErr(t, tr)
		}
		t.Fatalf("%s，任务提前进入终态 %s，步骤 %d，错误原因 %s", msg, tr.State, tr.Step, reason)
	}
	return tr
}

func terminal(tr taskRow) bool { return biz.TaskState(tr.State).Terminal() }

// count 返回超级用户执行计数 SQL 的结果。
func (r *taskRig) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, r.admin.QueryRow(t.Context(), sql, args...).Scan(&n))
	return n
}

// startImport 上传 body 并经用例创建导入任务（不经 gRPC）。
func (r *taskRig) startImport(t *testing.T, body []byte) uuid.UUID {
	t.Helper()
	ctx := r.ctx(t)
	g, err := r.tasks.uc.GenerateUploadURL(ctx, r.tenant, int64(len(body)))
	require.NoError(t, err)
	putObject(ctx, t, g.URL.URL, g.URL.Headers, body)
	task, err := r.tasks.uc.CreateImport(ctx, biz.CreateImportInput{
		TenantID: r.tenant, ProductID: r.product, UploadID: g.UploadID,
	})
	require.NoError(t, err)
	return task.ID
}

// download 签发结果文件的下载地址并下载解析。
func (r *taskRig) download(t *testing.T, kind biz.TaskKind, id uuid.UUID, file biz.TaskFileName) [][]string {
	t.Helper()
	g, err := r.tasks.uc.DownloadURL(r.ctx(t), kind, r.tenant, id, file)
	require.NoError(t, err)
	return readCSV(t, getObject(t.Context(), t, g.URL.URL))
}

// auditCount 返回租户内某个审计 subject 的条数。
func (r *taskRig) auditCount(t *testing.T, subject string) int {
	t.Helper()
	return r.count(t, `SELECT count(*) FROM mq_outbox WHERE tenant_id = $1 AND subject = $2`, r.tenant, subject)
}

// importResult 解析任务行的导入结果。
func importResult(t *testing.T, tr taskRow) biz.ImportResult {
	t.Helper()
	res, err := biz.ImportResultOf(&biz.Task{Result: []byte(tr.Result)})
	require.NoError(t, err)
	return res
}

// rowErr 返回任务行 error 的类别、reason 与 metadata。
func rowErr(t *testing.T, tr taskRow) (errorx.Code, string, map[string]string) {
	t.Helper()
	require.NotNil(t, tr.Error)
	st := &statuspb.Status{}
	require.NoError(t, protojson.Unmarshal([]byte(*tr.Error), st))
	return taskErr(st)
}

// gate 是阻塞步骤的闸门：open 之前 wait 阻塞（ctx 结束时返回其错误）。
type gate struct {
	ch   chan struct{}
	once sync.Once
}

func newGate() *gate { return &gate{ch: make(chan struct{})} }

func (g *gate) open() { g.once.Do(func() { close(g.ch) }) }

func (g *gate) wait(ctx context.Context) error {
	select {
	case <-g.ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestImportTaskCancel 覆盖取消：排队中的任务连续取消两次，第二次成功且只有一条审计；运行中的任务在步骤之间请求取消后，下一步
// 不再建设备（框架不调用该步的 Apply），收尾写出明细后为 CANCELED，failed_count 含 NOT_PROCESSED 行，已取消的任务再次取消返回
// 当前任务且没有新审计；活动任务数恢复、暂存行被删除。
func TestImportTaskCancel(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions())
	ctx := r.ctx(t)

	u := watchTasks(t, r)
	queued := r.startImport(t, importFile(validRows("q", 3)...))
	u.expect(t, biz.TaskKindImport, queued)
	for range 2 {
		task, err := r.tasks.uc.CancelTask(ctx, biz.TaskKindImport, r.tenant, queued)
		require.NoError(t, err)
		assert.Equal(t, biz.TaskCanceled, task.State)
	}
	assert.Equal(t, 1, r.auditCount(t, "audit.device.device_import_task.canceled"))
	assert.Equal(t, 0, r.row(t, queued).ActiveTasks)
	u.expect(t, biz.TaskKindImport, queued, taskPoint{eventv1.TaskUpdate_STATE_CANCELED, 0})

	hold := newGate()
	stop := r.run(t, biz.TaskKindImport, &stepHook{before: func(ctx context.Context, lt *lro.Task, final bool) error {
		if !final && lt.Step == 2 {
			return hold.wait(ctx)
		}
		return nil
	}})
	defer stop()
	id := r.startImport(t, importFile(validRows("c", 1500)...))
	r.waitRow(t, id, "第 1 批已提交", func(tr taskRow) bool { return tr.Step == 2 })
	u.expect(t, biz.TaskKindImport, id, runningAt(0), runningAt(33))
	for range 2 {
		task, err := r.tasks.uc.CancelTask(ctx, biz.TaskKindImport, r.tenant, id)
		require.NoError(t, err)
		assert.True(t, task.CancelRequested)
		assert.Equal(t, biz.TaskRunning, task.State)
	}
	assert.Equal(t, 2, r.auditCount(t, "audit.device.device_import_task.canceled"), "运行中连续取消两次只有一条审计")
	u.expect(t, biz.TaskKindImport, id) // 只设置取消标记不推送
	hold.open()
	tr := r.waitRow(t, id, "任务结束", terminal)
	assert.Equal(t, string(biz.TaskCanceled), tr.State)
	u.expect(t, biz.TaskKindImport, id, taskPoint{eventv1.TaskUpdate_STATE_CANCELED, 33})
	res := importResult(t, tr)
	assert.Equal(t, biz.ImportResult{TotalRows: 1500, CreatedCount: 500, FailedCount: 1000},
		biz.ImportResult{TotalRows: res.TotalRows, CreatedCount: res.CreatedCount, FailedCount: res.FailedCount})
	assert.Equal(t, 500, r.count(t, `SELECT count(*) FROM device WHERE tenant_id = $1`, r.tenant), "取消后不再建设备")
	assert.Equal(t, map[string]int{"NOT_PROCESSED": 1000},
		reasons(r.download(t, biz.TaskKindImport, id, biz.TaskFileFailures)))
	assert.Len(t, r.download(t, biz.TaskKindImport, id, biz.TaskFileResult), 501)
	assert.Equal(t, 0, tr.Staging)
	assert.Equal(t, 0, tr.ActiveTasks)
	task, err := r.tasks.uc.CancelTask(ctx, biz.TaskKindImport, r.tenant, id)
	require.NoError(t, err, "已取消的任务再次取消返回当前任务")
	assert.Equal(t, biz.TaskCanceled, task.State)
	assert.Equal(t, 2, r.auditCount(t, "audit.device.device_import_task.canceled"))
}

// TestImportTaskFinishingCancel 覆盖收尾中（目标 FAILED）再次取消：返回 DEVICE_TASK_FINISHED（metadata state 为目标终态），
// 没有审计，终态仍为 FAILED（配额不足）。
func TestImportTaskFinishingCancel(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions(), func(c *conf.Config) { c.Quota.DevicesPerTenant = 600 })
	hold := newGate()
	stop := r.run(t, biz.TaskKindImport, &stepHook{before: func(ctx context.Context, _ *lro.Task, final bool) error {
		if final {
			return hold.wait(ctx)
		}
		return nil
	}})
	defer stop()
	id := r.startImport(t, importFile(validRows("f", 1200)...))
	r.waitRow(t, id, "进入收尾", func(tr taskRow) bool { return tr.Pending == string(biz.TaskFailed) })
	_, err := r.tasks.uc.CancelTask(r.ctx(t), biz.TaskKindImport, r.tenant, id)
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, biz.ErrDeviceTaskFinished.Reason(), xe.Reason())
	assert.Equal(t, "STATE_FAILED", xe.Metadata()["state"])
	assert.Equal(t, 0, r.auditCount(t, "audit.device.device_import_task.canceled"))
	hold.open()
	tr := r.waitRow(t, id, "任务结束", terminal)
	assert.Equal(t, string(biz.TaskFailed), tr.State)
	assert.False(t, tr.CancelRequested)
	_, reason, _ := rowErr(t, tr)
	assert.Equal(t, errorx.ReasonQuotaExceeded, reason)
}

// TestImportTaskTombstone 覆盖导入期间产品被删除：看到墓碑的一步全部行与其余 pending 行失败为 DEVICE_PRODUCT_NOT_FOUND，任务经
// 收尾失败；已建的设备列在 result.csv 中，计数与行一致。
func TestImportTaskTombstone(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions())
	hold := newGate()
	stop := r.run(t, biz.TaskKindImport, &stepHook{before: func(ctx context.Context, lt *lro.Task, final bool) error {
		if !final && lt.Step == 2 {
			return hold.wait(ctx)
		}
		return nil
	}})
	defer stop()
	id := r.startImport(t, importFile(validRows("t", 1500)...))
	r.waitRow(t, id, "第 1 批已提交", func(tr taskRow) bool { return tr.Step == 2 })
	_, err := r.admin.Exec(t.Context(), `UPDATE device_product_state SET tombstone_time = now(),
product_delete_time = now() WHERE product_id = $1`, r.product)
	require.NoError(t, err)
	hold.open()
	tr := r.waitRow(t, id, "任务结束", terminal)
	assert.Equal(t, string(biz.TaskFailed), tr.State)
	_, reason, md := rowErr(t, tr)
	assert.Equal(t, biz.ErrDeviceProductNotFound.Reason(), reason)
	assert.Equal(t, "products/"+r.product.String(), md["product"])
	res := importResult(t, tr)
	assert.Equal(t, 500, res.CreatedCount)
	assert.Equal(t, 1000, res.FailedCount)
	assert.Equal(t, map[string]int{"DEVICE_PRODUCT_NOT_FOUND": 1000},
		reasons(r.download(t, biz.TaskKindImport, id, biz.TaskFileFailures)))
	assert.Len(t, r.download(t, biz.TaskKindImport, id, biz.TaskFileResult), 501)
}

// TestImportTaskKillBetweenSteps 覆盖「每一步之间杀掉执行者后结果不变」：每一步的第一次 Apply 之后让事务回滚（提交前崩溃），
// 每一步提交后停止执行者、注入全部历史步骤消息的重复投递，再启动新的执行者；最终没有重复建设备、没有遗漏的行。
func TestImportTaskKillBetweenSteps(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions())
	u := watchTasks(t, r)
	rows := validRows("k", 1250)
	for i := range 50 {
		rows = append(rows, fmt.Sprintf("k-%05d,dup,,,", i+1))
	}
	id := r.startImport(t, importFile(rows...))
	var mu sync.Mutex
	crashed := map[string]bool{}
	hook := &stepHook{afterApply: func(lt *lro.Task, final bool) error {
		key := fmt.Sprintf("%d/%v", lt.Step, final)
		mu.Lock()
		defer mu.Unlock()
		if crashed[key] {
			return nil
		}
		crashed[key] = true
		return errors.New("模拟提交前崩溃")
	}}
	for runs := 0; ; runs++ {
		require.Less(t, runs, 20, "步骤过多")
		before := r.row(t, id)
		if terminal(before) {
			break
		}
		stop := r.run(t, biz.TaskKindImport, hook)
		r.waitRow(t, id, "推进一步", func(tr taskRow) bool {
			return tr.Step > before.Step || tr.Pending != before.Pending || terminal(tr)
		})
		stop()
		_, err := r.admin.Exec(t.Context(), `INSERT INTO mq_outbox (id, tenant_id, subject, ce_type, headers, payload,
created_at) SELECT gen_random_uuid(), tenant_id, subject, ce_type, headers, payload, now() FROM mq_outbox
WHERE tenant_id = $1 AND subject = 'task.device.import'`, r.tenant)
		require.NoError(t, err, "重复投递已执行过的步骤消息")
	}
	tr := r.row(t, id)
	assert.Equal(t, string(biz.TaskSucceeded), tr.State)
	res := importResult(t, tr)
	// 每个步骤都至少回滚一次，只有真正提交的进度与终态推送一次。
	u.expect(t, biz.TaskKindImport, id, runningAt(3), runningAt(42), runningAt(80), runningAt(99),
		taskPoint{eventv1.TaskUpdate_STATE_SUCCEEDED, 100})
	assert.Equal(t, 1300, res.TotalRows)
	assert.Equal(t, 1250, res.CreatedCount)
	assert.Equal(t, 50, res.FailedCount)
	assert.Equal(t, 1250, r.count(t, `SELECT count(DISTINCT name) FROM device WHERE tenant_id = $1`, r.tenant))
	assert.Equal(t, 1250, r.count(t, `SELECT count(*) FROM device WHERE tenant_id = $1`, r.tenant))
	assert.Equal(t, 1250, r.auditCount(t, "dom.device.device.changed"), "事件不因重做而重复")
	assert.Equal(t, 1250, r.count(t, `SELECT device_count FROM device_tenant_usage WHERE tenant_id = $1`, r.tenant))
	assert.Len(t, r.download(t, biz.TaskKindImport, id, biz.TaskFileResult), 1251)
	assert.Equal(t, 0, tr.Staging)
	mu.Lock()
	assert.GreaterOrEqual(t, len(crashed), 4, "step 0、两批与收尾都经历过提交前崩溃")
	mu.Unlock()
}

// TestImportTaskFinalizerFailurePreservesCounts 覆盖单批（≤ 500 行）导入在排入收尾后收尾步骤耗尽重投失败的场景：
// 最后一批 Finish 必须持久累计结果与进度，收尾失败且 OnTerminal 删清暂存行后，任务行仍保留已提交设备的计数，
// AfterTerminal 仍准确计入 iot_device_devices_created_total{source="import"}。
func TestImportTaskFinalizerFailurePreservesCounts(t *testing.T) {
	o := defaultTaskOptions()
	o.maxDeliver = 1
	r := newTaskRig(t, o)
	stop := r.run(t, biz.TaskKindImport, &stepHook{before: func(_ context.Context, _ *lro.Task, final bool) error {
		if final {
			return errors.New("模拟收尾阶段 S3 不可用")
		}
		return nil
	}})
	defer stop()
	u := watchTasks(t, r)
	id := r.startImport(t, importFile(validRows("fin", 300)...))
	tr := r.waitRow(t, id, "收尾失败进入终态", terminal)
	u.expect(t, biz.TaskKindImport, id, runningAt(0), runningAt(99),
		taskPoint{eventv1.TaskUpdate_STATE_FAILED, 99})
	assert.Equal(t, string(biz.TaskFailed), tr.State)
	assert.Equal(t, 99, tr.ProgressPercent)
	res := importResult(t, tr)
	assert.Equal(t, 300, res.TotalRows)
	assert.Equal(t, 300, res.CreatedCount, "最后一批 Finish 已持久累计创建数")
	assert.Equal(t, 0, res.FailedCount)
	assert.Equal(t, 0, tr.Staging)
	assert.Equal(t, 0, tr.ActiveTasks)
	assert.Equal(t, 300, r.count(t, `SELECT count(*) FROM device WHERE tenant_id = $1`, r.tenant))

	require.Eventually(t, func() bool {
		families, err := r.w.app.Metrics().Gather()
		if err != nil {
			return false
		}
		for _, mf := range families {
			if mf.GetName() != "iot_device_devices_created_total" {
				continue
			}
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "source" && lp.GetValue() == string(biz.CreateSourceImport) {
						return m.GetCounter().GetValue() == 300
					}
				}
			}
		}
		return false
	}, 10*time.Second, 20*time.Millisecond, "AfterTerminal 按已持久的 created_count 准确计数")
}

// seedExport 以超级用户为 rig 租户写入 n 台设备（名称 bulk-<序号>，带一个标签），返回写入的设备数。
func (r *taskRig) seedExport(t *testing.T, n int) {
	t.Helper()
	_, err := r.admin.Exec(t.Context(), `INSERT INTO device (id, tenant_id, product_id, product_key, name, tags,
secret_cipher, key_version, created_by, updated_by) SELECT gen_random_uuid(), $1, $2, 'a1B2c3D4e5F', 'bulk-' || g,
jsonb_build_object('k', g::text), '\x00', 1, 's', 's' FROM generate_series(1, $3::int) g`, r.tenant, r.product, n)
	require.NoError(t, err)
}

// exportCheckpoint 解析任务行的导出检查点。
func exportCheckpoint(t *testing.T, tr taskRow) biz.ExportCheckpoint {
	t.Helper()
	cp, err := biz.ExportCheckpointOf(&biz.Task{Checkpoint: []byte(tr.Checkpoint)})
	require.NoError(t, err)
	return cp
}

// TestExportResumeAndFrozenQuery 覆盖导出的分片续传与固化条件：条件引用动态分组，第一个分片上传后杀掉执行者并修改分组条件，
// 新的执行者按检查点续传（同一 upload_id、下一个分片号），结果仍按首步固化的条件生成；多个分片合成的文件行数正确。
func TestExportResumeAndFrozenQuery(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions())
	const rows = 90000
	r.seedExport(t, rows)
	group := idgen.New()
	_, err := r.admin.Exec(t.Context(), `INSERT INTO device_group (id, tenant_id, display_name, type, filter, created_by,
updated_by) VALUES ($1, $2, 'bulk', 'dynamic', 'device_name = "bulk-*"', 's', 's')`, group, r.tenant)
	require.NoError(t, err)
	task, err := r.tasks.uc.CreateExport(r.ctx(t), r.tenant, `group="deviceGroups/`+group.String()+`"`)
	require.NoError(t, err)

	hold := newGate()
	stop := r.run(t, biz.TaskKindExport, &stepHook{before: func(ctx context.Context, lt *lro.Task, _ bool) error {
		if lt.Step == 2 {
			return hold.wait(ctx)
		}
		return nil
	}})
	first := r.waitRow(t, task.ID, "第一个分片已上传", func(tr taskRow) bool { return tr.Step == 2 })
	stop()
	cp := exportCheckpoint(t, first)
	require.Len(t, cp.Parts, 1)
	assert.Equal(t, int64(rows), cp.Total)
	_, err = r.admin.Exec(t.Context(), `UPDATE device_group SET filter = 'device_name = "none*"' WHERE id = $1`, group)
	require.NoError(t, err)

	r.run(t, biz.TaskKindExport, nil)
	tr := r.waitRow(t, task.ID, "任务结束", terminal)
	require.Equal(t, string(biz.TaskSucceeded), tr.State, tr.Error)
	final := exportCheckpoint(t, tr)
	assert.Equal(t, cp.UploadID, final.UploadID, "续传同一个分片上传")
	assert.GreaterOrEqual(t, len(final.Parts), 2)
	records := r.download(t, biz.TaskKindExport, task.ID, biz.TaskFileDevices)
	assert.Len(t, records, rows+1, "按首步固化的条件导出")
	assert.Equal(t, 0, tr.ActiveTasks)
}

// TestExportAbortOnCancelAndFailure 覆盖失败或取消后分片上传被中止：第一个分片之后取消（直接 CANCELED），以及下一步在最后一次
// 投递仍失败（FAILED），两者的终态钩子都中止已记入检查点的分片上传。
func TestExportAbortOnCancelAndFailure(t *testing.T) {
	o := defaultTaskOptions()
	o.maxDeliver = 1
	r := newTaskRig(t, o)
	r.seedExport(t, 90000)
	objects := data.NewTaskObjects(r.w.objects)
	aborted := func(id uuid.UUID, uploadID string) bool {
		_, err := objects.UploadExportPart(t.Context(), r.tenant, id, uploadID, 9, []byte("x"))
		return errors.Is(err, biz.ErrObjectNotFound)
	}

	canceled, err := r.tasks.uc.CreateExport(r.ctx(t), r.tenant, "")
	require.NoError(t, err)
	failing, err := r.tasks.uc.CreateExport(r.ctx(t), r.tenant, "")
	require.NoError(t, err)
	hold := newGate()
	stop := r.run(t, biz.TaskKindExport, &stepHook{before: func(ctx context.Context, lt *lro.Task, _ bool) error {
		switch {
		case lt.Step == 2 && lt.ID == failing.ID:
			return errors.New("模拟依赖不可用")
		case lt.Step == 2:
			return hold.wait(ctx)
		}
		return nil
	}})
	defer stop()
	first := r.waitRow(t, canceled.ID, "第一个分片已上传", func(tr taskRow) bool { return tr.Step == 2 })
	_, err = r.tasks.uc.CancelTask(r.ctx(t), biz.TaskKindExport, r.tenant, canceled.ID)
	require.NoError(t, err)
	hold.open()
	tr := r.waitRow(t, canceled.ID, "任务结束", terminal)
	assert.Equal(t, string(biz.TaskCanceled), tr.State)
	uploadID := exportCheckpoint(t, first).UploadID
	require.Eventually(t, func() bool { return aborted(canceled.ID, uploadID) }, 30*time.Second, 50*time.Millisecond,
		"取消后分片上传被中止")

	tr = r.waitRow(t, failing.ID, "任务结束", terminal)
	assert.Equal(t, string(biz.TaskFailed), tr.State)
	uploadID = exportCheckpoint(t, tr).UploadID
	require.NotEmpty(t, uploadID)
	require.Eventually(t, func() bool { return aborted(failing.ID, uploadID) }, 30*time.Second, 50*time.Millisecond,
		"失败后分片上传被中止")
	_, err = r.tasks.uc.DownloadURL(r.ctx(t), biz.TaskKindExport, r.tenant, failing.ID, biz.TaskFileDevices)
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, biz.FileRuleAbsent, xe.Metadata()["rule"])
}

// TestExportSlowObjectStorage 覆盖 S3 慢响应：对象存储接受连接但不响应时，步骤内 S3 调用在截止时间内以 UNAVAILABLE 结束，
// 最后一次投递把任务置为 FAILED，失败原因是 S3 的 UNAVAILABLE 而不是处理超时（DEADLINE_EXCEEDED）。
func TestExportSlowObjectStorage(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		var conns []net.Conn
		defer func() {
			for _, c := range conns {
				_ = c.Close()
			}
		}()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns = append(conns, c) // 接受但从不响应
		}
	}()
	o := defaultTaskOptions()
	o.maxDeliver, o.s3ReadBudget, o.s3WriteBudget = 1, 500*time.Millisecond, 500*time.Millisecond
	r := newTaskRig(t, o, func(c *conf.Config) {
		c.OSS.Endpoint, c.OSS.RequestTimeout, c.OSS.MaxAttempts = "http://"+ln.Addr().String(), 30*time.Second, 1
	})
	task, err := r.tasks.uc.CreateExport(r.ctx(t), r.tenant, "")
	require.NoError(t, err)
	r.run(t, biz.TaskKindExport, nil)
	tr := r.waitRow(t, task.ID, "任务结束", terminal)
	assert.Equal(t, string(biz.TaskFailed), tr.State)
	code, reason, _ := rowErr(t, tr)
	assert.Equal(t, errorx.CodeUnavailable, code, "S3 慢响应以 UNAVAILABLE 结束")
	assert.Equal(t, errorx.ReasonUnavailable, reason)
	assert.False(t, strings.Contains(*tr.Error, "DEADLINE_EXCEEDED"))
}
