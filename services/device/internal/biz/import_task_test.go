package biz_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// 导入导出任务用例的单测：真实用例 + mock 仓储；任务存储用按 pkg/lro 语义实现的内存替身（取消的状态机），步骤结果用记录替身。

const testUploadBytes = 1 << 10

// fakeTaskStore 是内存中的任务存储，取消语义与 pkg/lro.Store.RequestCancel 相同。
type fakeTaskStore struct {
	mu        sync.Mutex
	now       time.Time
	tasks     map[uuid.UUID]*biz.Task
	committed int
	lists     []biz.TaskListQuery
}

func newFakeTaskStore() *fakeTaskStore {
	return &fakeTaskStore{now: testNow, tasks: map[uuid.UUID]*biz.Task{}}
}

func clone(t *biz.Task) *biz.Task {
	c := *t
	return &c
}

func (s *fakeTaskStore) Create(_ context.Context, t *biz.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t.State, t.CreatedAt = biz.TaskQueued, s.now
	s.tasks[t.ID] = clone(t)
	return nil
}

// put 直接写入任务（模拟执行者推进后的状态）。
func (s *fakeTaskStore) put(t *biz.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[t.ID] = clone(t)
}

func (s *fakeTaskStore) get(id uuid.UUID) *biz.Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	return clone(s.tasks[id])
}

func (s *fakeTaskStore) Get(_ context.Context, kind biz.TaskKind, tenantID, id uuid.UUID) (*biz.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok || t.Kind != kind || t.TenantID != tenantID {
		return nil, biz.TaskNotFound(kind, id)
	}
	return clone(t), nil
}

func (s *fakeTaskStore) RequestCancel(_ context.Context, kind biz.TaskKind, tenantID, id uuid.UUID, _ string,
) (*biz.Task, bool, func(context.Context), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok || t.Kind != kind || t.TenantID != tenantID {
		return nil, false, nil, biz.TaskNotFound(kind, id)
	}
	changed := false
	switch {
	case t.State == biz.TaskQueued:
		t.State, changed = biz.TaskCanceled, true
	case t.State == biz.TaskCanceled || t.PendingState == biz.TaskCanceled:
	case t.State == biz.TaskRunning && t.PendingState == "":
		changed = !t.CancelRequested
		t.CancelRequested = true
	default:
		state := t.State
		if t.PendingState != "" {
			state = t.PendingState
		}
		return nil, false, nil, biz.TaskFinished(state)
	}
	return clone(t), changed, func(context.Context) {
		s.mu.Lock()
		s.committed++
		s.mu.Unlock()
	}, nil
}

func (s *fakeTaskStore) filter(kind biz.TaskKind, tenantID uuid.UUID, q biz.TaskListQuery) []*biz.Task {
	var out []*biz.Task
	for _, t := range s.tasks {
		if t.Kind == kind && t.TenantID == tenantID && (q.Creator == "" || t.CreatedBy == q.Creator) {
			out = append(out, clone(t))
		}
	}
	return out
}

func (s *fakeTaskStore) List(_ context.Context, kind biz.TaskKind, tenantID uuid.UUID, q biz.TaskListQuery,
) ([]*biz.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists = append(s.lists, q)
	return s.filter(kind, tenantID, q), nil
}

func (s *fakeTaskStore) Count(_ context.Context, kind biz.TaskKind, tenantID uuid.UUID, q biz.TaskListQuery,
) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.filter(kind, tenantID, q))), nil
}

// outcome 记录步骤给出的结果。
type outcome struct {
	calls      []string
	checkpoint []byte
	result     []byte
	progress   int
	to         biz.TaskState
	err        error
}

func (o *outcome) Advance(checkpoint, result []byte, progress int) error {
	o.calls = append(o.calls, "advance")
	o.checkpoint, o.result, o.progress = checkpoint, result, progress
	return nil
}

func (o *outcome) Succeed(result []byte) error {
	o.calls = append(o.calls, "succeed")
	o.result = result
	return nil
}

func (o *outcome) Fail(err error) error {
	o.calls = append(o.calls, "fail")
	o.err = err
	return nil
}

func (o *outcome) Finish(to biz.TaskState, result []byte, progress int, err error) error {
	o.calls = append(o.calls, "finish")
	o.to, o.result, o.progress, o.err = to, result, progress, err
	return nil
}

// importResult 解析步骤写入的导入结果。
func (o *outcome) importResult(t *testing.T) biz.ImportResult {
	t.Helper()
	var r biz.ImportResult
	require.NoError(t, json.Unmarshal(o.result, &r))
	return r
}

// taskEnv 是任务用例的测试环境。
type taskEnv struct {
	store    *fakeTaskStore
	usage    *mock.MockTaskUsageRepo
	devUsage *mock.MockUsageRepo
	rows     *mock.MockImportRowRepo
	sp       *mock.MockSavepointer
	objects  *mock.MockTaskObjects
	exports  *mock.MockExportQueryRepo
	refs     *mock.MockFilterRefRepo
	devices  *mock.MockDeviceRepo
	states   *mock.MockProductStateRepo
	products *mock.MockProductCatalog
	secrets  *mock.MockDeviceSecrets
	events   *mock.MockEventPublisher
	auditor  *mock.MockAuditor
	batch    *fakeLimiter
	metrics  *fakeMetrics
	clock    *clock.Fake
	scope    fakeScope
	txCalls  []string
	deps     biz.TaskDeps
	uc       *biz.TaskUsecase
}

func newTaskEnv(t *testing.T) *taskEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &taskEnv{
		store: newFakeTaskStore(), usage: mock.NewMockTaskUsageRepo(ctrl), devUsage: mock.NewMockUsageRepo(ctrl),
		rows: mock.NewMockImportRowRepo(ctrl), sp: mock.NewMockSavepointer(ctrl), objects: mock.NewMockTaskObjects(ctrl),
		exports: mock.NewMockExportQueryRepo(ctrl), refs: mock.NewMockFilterRefRepo(ctrl),
		devices: mock.NewMockDeviceRepo(ctrl), states: mock.NewMockProductStateRepo(ctrl),
		products: mock.NewMockProductCatalog(ctrl), secrets: mock.NewMockDeviceSecrets(ctrl),
		events: mock.NewMockEventPublisher(ctrl), auditor: mock.NewMockAuditor(ctrl), batch: &fakeLimiter{},
		metrics: &fakeMetrics{counts: map[string]int{}}, clock: clock.NewFake(testNow),
	}
	tx := directTx{mu: &sync.Mutex{}, calls: &e.txCalls}
	rules := biz.NewDeviceUsecase(biz.DeviceDeps{Products: e.products, Scope: e.scope, Metrics: e.metrics})
	e.deps = biz.TaskDeps{
		Journal: &scopeRecorder{},
		Tx:      tx, Tasks: e.store, Usage: e.usage, DeviceUsage: e.devUsage, Rows: e.rows, Savepoints: e.sp,
		Objects: e.objects, Exports: e.exports, FilterRefs: e.refs, Devices: e.devices, ProductStates: e.states,
		Secrets: e.secrets, Events: e.events, Auditor: e.auditor, Scope: e.scope, Clock: e.clock, IDs: &seqIDs{},
		BatchLimiter: e.batch, Metrics: e.metrics, Rules: rules,
		Limits: biz.TaskLimits{
			ActiveTasks: 5, UploadsPerDay: 50, ExportsPerDay: 20, ImportMaxRows: 100, ImportMaxBytes: testUploadBytes,
			ExportMaxRows: 2000, DevicesPerTenant: 100, URLTTL: 15 * time.Minute,
		},
	}
	e.uc = biz.NewTaskUsecase(e.deps)
	return e
}

// rebuild 以修改后的依赖重建用例。
func (e *taskEnv) rebuild(mutate func(d *biz.TaskDeps)) {
	mutate(&e.deps)
	e.uc = biz.NewTaskUsecase(e.deps)
}

// captureAudit 记录写入的审计（可多次调用）。
func (e *taskEnv) captureAudit(out *[]biz.AuditEntry) *gomock.Call {
	return e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, entries ...biz.AuditEntry) error {
			*out = append(*out, entries...)
			return nil
		}).AnyTimes()
}

// importTask 返回 testUser 创建的导入任务（state、步骤与结果由调用方修改）。
func importTask(state biz.TaskState) *biz.Task {
	params, err := json.Marshal(biz.ImportParams{
		ProductID: testProduct, ProductKey: "a1B2c3D4e5F", DepartmentID: deptA, UploadID: uploadID,
		Actor: biz.ActorSnapshot{Type: principal.TypeUser, ID: testUserID, TenantID: testTenant.String()},
	})
	if err != nil {
		panic(err)
	}
	return &biz.Task{
		ID: taskID, TenantID: testTenant, Kind: biz.TaskKindImport, State: state, Params: params, CreatedBy: testUser,
		CreatedAt: testNow,
	}
}

var (
	taskID   = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000c1")
	uploadID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")
)

// withResult 写入任务的累计结果。
func withResult(t *biz.Task, r any) *biz.Task {
	raw, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	t.Result = raw
	return t
}

func TestGenerateUploadURL(t *testing.T) {
	t.Parallel()
	quota := biz.QuotaExceeded(biz.QuotaImportUploadsPerTenantPerDay)
	tests := []struct {
		name     string
		size     int64
		limitErr error
		quotaErr error
		reason   string
	}{
		{name: "too_large", size: testUploadBytes + 1, reason: biz.ErrDeviceImportFileInvalid.Reason()},
		{name: "rate_limited", size: 10, limitErr: biz.RateLimited(time.Second), reason: errorx.ReasonRateLimited},
		{name: "daily_quota", size: 10, quotaErr: quota, reason: errorx.ReasonQuotaExceeded},
		{name: "ok", size: 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			e.batch.err = tt.limitErr
			var audits []biz.AuditEntry
			if tt.reason == "" || tt.quotaErr != nil {
				e.objects.EXPECT().PresignUpload(gomock.Any(), testTenant, gomock.Any(), tt.size, testUser, 15*time.Minute).
					Return(biz.PresignedURL{URL: "https://s3/x", Expires: testNow.Add(15 * time.Minute)}, nil)
				e.captureAudit(&audits)
				day := time.Date(testNow.Year(), testNow.Month(), testNow.Day(), 0, 0, 0, 0, time.UTC)
				e.usage.EXPECT().AddImportUpload(gomock.Any(), testTenant, day, 50).Return(tt.quotaErr)
			}
			g, err := e.uc.GenerateUploadURL(adminCtx(), testTenant, tt.size)
			if tt.reason != "" {
				assert.Equal(t, tt.reason, reasonOf(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "https://s3/x", g.URL.URL)
			assert.Equal(t, []string{"device_import_upload.upload_url_generated"}, actions(audits))
			assert.Equal(t, &biz.ImportUploadAudit{
				UploadID: g.UploadID, ContentLength: 10,
				ExpireTime: testNow.Add(15 * time.Minute),
			}, audits[0].New)
			assert.Equal(t, []int{1}, e.batch.calls)
		})
	}
}

func TestCreateImport(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		orgID    uuid.UUID
		info     biz.UploadInfo
		statErr  error
		prodErr  error
		quotaErr error
		reason   string
		rule     string
	}{
		{
			name: "upload_missing", statErr: fmt.Errorf("x: %w", biz.ErrObjectNotFound),
			reason: biz.ErrDeviceImportFileInvalid.Reason(), rule: biz.FileRuleUploadNotFound,
		},
		{
			name: "others_upload", info: biz.UploadInfo{Size: 10, Creator: otherUser},
			reason: biz.ErrDeviceImportFileInvalid.Reason(), rule: biz.FileRuleUploadNotFound,
		},
		{
			name: "too_large", info: biz.UploadInfo{Size: testUploadBytes + 1, Creator: testUser},
			reason: biz.ErrDeviceImportFileInvalid.Reason(), rule: biz.FileRuleTooLarge,
		},
		{name: "storage_unavailable", statErr: biz.ErrUnavailable, reason: errorx.ReasonUnavailable},
		{name: "product_not_found", prodErr: biz.ErrProductNotInCatalog, reason: "DEVICE_PRODUCT_NOT_FOUND"},
		{name: "department_invalid", orgID: deptGone, reason: "DEVICE_DEPARTMENT_INVALID"},
		{
			name: "active_quota", info: biz.UploadInfo{Size: 10, Creator: testUser},
			quotaErr: biz.QuotaExceeded(biz.QuotaActiveTasksPerTenant), reason: errorx.ReasonQuotaExceeded,
		},
		{name: "ok", info: biz.UploadInfo{Size: 10, Creator: testUser}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).
				Return(product(biz.NodeTypeDirect), tt.prodErr)
			if tt.prodErr == nil && tt.orgID == uuid.Nil {
				e.objects.EXPECT().StatUpload(gomock.Any(), testTenant, uploadID).Return(tt.info, tt.statErr)
			}
			var audits []biz.AuditEntry
			e.captureAudit(&audits)
			if tt.reason == "" || tt.quotaErr != nil {
				e.usage.EXPECT().AddActiveTask(gomock.Any(), testTenant, 5).Return(tt.quotaErr)
			}
			task, err := e.uc.CreateImport(adminCtx(), biz.CreateImportInput{
				TenantID: testTenant, ProductID: testProduct, OrgID: tt.orgID, UploadID: uploadID,
			})
			if tt.reason != "" {
				assert.Equal(t, tt.reason, reasonOf(err))
				if tt.rule != "" {
					var xe *errorx.Error
					require.ErrorAs(t, err, &xe)
					assert.Equal(t, tt.rule, xe.Metadata()["rule"])
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, biz.TaskQueued, task.State)
			assert.Equal(t, testUser, task.CreatedBy)
			params, err := biz.ImportParamsOf(task)
			require.NoError(t, err)
			assert.Equal(t, biz.ImportParams{
				ProductID: testProduct, ProductKey: "a1B2c3D4e5F", UploadID: uploadID,
				Actor: biz.ActorSnapshot{Type: principal.TypeUser, ID: testUserID, TenantID: testTenant.String()},
			}, params)
			assert.Equal(t, []string{"device_import_task.created"}, actions(audits))
			assert.Equal(t, biz.TaskResourceName(biz.TaskKindImport, task.ID), audits[0].ResourceName)
			assert.Equal(t, []string{"tx"}, e.txCalls)
		})
	}
}

// TestImportParseStep 覆盖 step 0：文件不存在、过大、整体不合法时直接失败（不生成明细），对象存储不可用时按重投处理；
// 合法文件写入暂存行并推进，全部行不合法时直接排入收尾（目标成功）。
func TestImportParseStep(t *testing.T) {
	t.Parallel()
	valid := []byte("deviceName,displayName\r\ndev-0001,a\r\nab,b\r\ndev-0001,c\r\ndev-0002,\r\n")
	tests := []struct {
		name    string
		data    []byte
		readErr error
		retry   bool
		rule    string
		calls   []string
	}{
		{name: "missing", readErr: biz.ErrObjectNotFound, rule: biz.FileRuleUploadNotFound, calls: []string{"fail"}},
		{name: "too_large", readErr: biz.ErrObjectTooLarge, rule: biz.FileRuleTooLarge, calls: []string{"fail"}},
		{name: "unavailable", readErr: biz.ErrUnavailable, retry: true},
		{name: "bad_header", data: []byte("name\r\nx\r\n"), rule: biz.FileRuleHeader, calls: []string{"fail"}},
		{name: "all_invalid", data: []byte("deviceName\r\nab\r\n"), calls: []string{"finish"}},
		{name: "ok", data: valid, calls: []string{"advance"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			task := importTask(biz.TaskRunning)
			e.objects.EXPECT().ReadUpload(gomock.Any(), testTenant, uploadID, int64(testUploadBytes)).
				Return(tt.data, tt.readErr)
			p, err := e.uc.PrepareImportParse(context.Background(), task)
			if tt.retry {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			var inserted []biz.ImportRow
			e.rows.EXPECT().InsertRows(gomock.Any(), testTenant, taskID, gomock.Any()).DoAndReturn(
				func(_ context.Context, _, _ uuid.UUID, rows []biz.ImportRow) error {
					inserted = rows
					return nil
				}).MaxTimes(1)
			out := &outcome{}
			require.NoError(t, e.uc.ApplyImportParse(context.Background(), task, p, out))
			assert.Equal(t, tt.calls, out.calls)
			switch tt.name {
			case "ok":
				require.Len(t, inserted, 4)
				assert.Equal(t, biz.ImportResult{TotalRows: 4, FailedCount: 2}, out.importResult(t))
				assert.Equal(t, 50, out.progress)
				assert.Nil(t, out.checkpoint)
			case "all_invalid":
				assert.Equal(t, biz.TaskSucceeded, out.to)
				assert.NoError(t, out.err)
				assert.Equal(t, biz.ImportResult{TotalRows: 1, FailedCount: 1}, out.importResult(t))
				assert.Equal(t, 99, out.progress)
			default:
				var xe *errorx.Error
				require.ErrorAs(t, out.err, &xe)
				assert.Equal(t, biz.ErrDeviceImportFileInvalid.Reason(), xe.Reason())
				assert.Equal(t, tt.rule, xe.Metadata()["rule"])
			}
		})
	}
}

// pendingRows 返回 n 个 pending 行（行号从 first 起）。
func pendingRows(first, n int) []biz.ImportRow {
	rows := make([]biz.ImportRow, n)
	for i := range rows {
		rows[i] = biz.ImportRow{
			ID: uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", 900+first+i)), RowNumber: first + i,
			DeviceName: fmt.Sprintf("dev-%04d", first+i), Status: biz.ImportRowPending,
			Settings: biz.DeviceSettings{DisplayName: "n", Tags: map[string]string{"k": "v"}},
		}
	}
	return rows
}

func TestPrepareImportBatch(t *testing.T) {
	t.Parallel()
	t.Run("ok", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		rows := pendingRows(1, 2)
		e.rows.EXPECT().PendingRows(gomock.Any(), testTenant, taskID, biz.ImportBatchSize).Return(rows, nil)
		e.secrets.EXPECT().Generate().Return(strings.Repeat("S", 32)).Times(2)
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).Return(sealedSecret, nil).Times(2)
		b, err := e.uc.PrepareImportBatch(context.Background(), importTask(biz.TaskRunning))
		require.NoError(t, err)
		require.Len(t, b.Devices, 2)
		d := b.Devices[0]
		assert.Equal(t, "dev-0001", d.Name)
		assert.Equal(t, testUser, d.CreatedBy, "设备的创建者为任务创建者")
		assert.Equal(t, deptA, d.OrgID, "部门取任务参数")
		assert.Equal(t, map[string]string{"k": "v"}, d.Tags)
		assert.Equal(t, testProduct, d.ProductID)
		assert.NotEqual(t, b.Devices[0].ID, b.Devices[1].ID)
		assert.Equal(t, []string{"ro"}, e.txCalls, "读取暂存行是只读短事务，加密在事务外")
	})
	t.Run("kms_unavailable", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		e.rows.EXPECT().PendingRows(gomock.Any(), testTenant, taskID, biz.ImportBatchSize).Return(pendingRows(1, 1), nil)
		e.secrets.EXPECT().Generate().Return(strings.Repeat("S", 32))
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).Return(biz.SealedSecret{}, errBoom)
		_, err := e.uc.PrepareImportBatch(context.Background(), importTask(biz.TaskRunning))
		assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err))
	})
}

// batchOf 返回 n 个 pending 行与对应设备组成的批次。
func batchOf(first, n int) *biz.ImportBatch {
	b := &biz.ImportBatch{Rows: pendingRows(first, n)}
	for i := range b.Rows {
		b.Devices = append(b.Devices, &biz.Device{
			ID: uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", 500+first+i)), TenantID: testTenant,
			ProductID: testProduct, ProductKey: "a1B2c3D4e5F", Name: b.Rows[i].DeviceName, Enabled: true,
			CredentialRevision: 1, Revision: 1, CreatedBy: testUser, UpdatedBy: testUser,
		})
		b.Sealed = append(b.Sealed, sealedSecret)
	}
	return b
}

// TestApplyImportBatch 覆盖分步建设备：部分与已有设备重名、墓碑（本批与其余 pending 行失败）、配额不足（回滚到保存点、整批
// 失败）、没有 pending 行与写入失败。
func TestApplyImportBatch(t *testing.T) {
	t.Parallel()
	running := func(total, created, failed int) *biz.Task {
		return withResult(importTask(biz.TaskRunning),
			biz.ImportResult{TotalRows: total, CreatedCount: created, FailedCount: failed})
	}
	savepoint := func(e *taskEnv, rolledBack *bool) {
		e.sp.EXPECT().InSavepoint(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, fn func(context.Context) error) error {
				err := fn(ctx)
				*rolledBack = err != nil
				return err
			})
	}

	t.Run("duplicates_then_advance", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		b := batchOf(1, 3)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(false, nil)
		var rolledBack bool
		savepoint(e, &rolledBack)
		e.devices.EXPECT().InsertDevices(gomock.Any(), b.Devices, b.Sealed).Return([]*biz.Device{b.Devices[0], b.Devices[2]}, nil)
		e.devUsage.EXPECT().AddDevices(gomock.Any(), testTenant, 2, 100).Return(nil)
		e.rows.EXPECT().MarkCreated(gomock.Any(), testTenant, map[uuid.UUID]uuid.UUID{
			b.Rows[0].ID: b.Devices[0].ID, b.Rows[2].ID: b.Devices[2].ID,
		}).Return(nil)
		e.rows.EXPECT().MarkFailed(gomock.Any(), testTenant, []uuid.UUID{b.Rows[1].ID}, biz.RowReasonDuplicated, "").
			Return(nil)
		var events []biz.Event
		e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, evs ...biz.Event) error {
			events = append(events, evs...)
			return nil
		})
		var audits []biz.AuditEntry
		e.captureAudit(&audits)
		out := &outcome{}
		require.NoError(t, e.uc.ApplyImportBatch(context.Background(), running(10, 0, 1), b, out))
		assert.False(t, rolledBack)
		assert.Equal(t, []string{"advance"}, out.calls)
		assert.Equal(t, biz.ImportResult{TotalRows: 10, CreatedCount: 2, FailedCount: 2}, out.importResult(t))
		assert.Equal(t, 40, out.progress)
		require.Len(t, events, 2)
		assert.Equal(t, []string{"device.created", "device.created"}, actions(audits))
		for _, a := range audits {
			require.NotNil(t, a.Actor)
			assert.Equal(t, testUserID, a.Actor.ID, "审计的操作者为任务创建者")
		}
		assert.Equal(t, testUserID, events[0].Actor.ID)
	})

	t.Run("last_batch_finishes", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		b := batchOf(9, 2)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(false, nil)
		var rolledBack bool
		savepoint(e, &rolledBack)
		e.devices.EXPECT().InsertDevices(gomock.Any(), b.Devices, b.Sealed).Return(nil, nil)
		e.rows.EXPECT().MarkFailed(gomock.Any(), testTenant, []uuid.UUID{b.Rows[0].ID, b.Rows[1].ID},
			biz.RowReasonDuplicated, "").Return(nil)
		out := &outcome{}
		require.NoError(t, e.uc.ApplyImportBatch(context.Background(), running(10, 8, 0), b, out))
		assert.Equal(t, []string{"finish"}, out.calls)
		assert.Equal(t, biz.TaskSucceeded, out.to)
		assert.Equal(t, biz.ImportResult{TotalRows: 10, CreatedCount: 8, FailedCount: 2}, out.importResult(t))
		assert.Equal(t, 99, out.progress)
	})

	t.Run("tombstone", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		b := batchOf(1, 2)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(true, nil)
		e.rows.EXPECT().MarkFailed(gomock.Any(), testTenant, []uuid.UUID{b.Rows[0].ID, b.Rows[1].ID},
			biz.RowReasonProductGone, "").Return(nil)
		e.rows.EXPECT().FailPending(gomock.Any(), testTenant, taskID, biz.RowReasonProductGone, "").Return(7, nil)
		out := &outcome{}
		require.NoError(t, e.uc.ApplyImportBatch(context.Background(), running(10, 1, 0), b, out))
		assert.Equal(t, []string{"finish"}, out.calls)
		assert.Equal(t, biz.TaskFailed, out.to)
		assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", reasonOf(out.err))
		assert.Equal(t, biz.ImportResult{TotalRows: 10, CreatedCount: 1, FailedCount: 9}, out.importResult(t))
		assert.Equal(t, 99, out.progress)
	})

	t.Run("quota_exceeded", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		b := batchOf(1, 2)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(false, nil)
		var rolledBack bool
		savepoint(e, &rolledBack)
		e.devices.EXPECT().InsertDevices(gomock.Any(), b.Devices, b.Sealed).Return(b.Devices, nil)
		e.devUsage.EXPECT().AddDevices(gomock.Any(), testTenant, 2, 100).
			Return(biz.QuotaExceeded(biz.QuotaDevicesPerTenant))
		e.rows.EXPECT().MarkFailed(gomock.Any(), testTenant, []uuid.UUID{b.Rows[0].ID, b.Rows[1].ID},
			biz.RowReasonQuota, "").Return(nil)
		out := &outcome{}
		require.NoError(t, e.uc.ApplyImportBatch(context.Background(), running(10, 0, 0), b, out))
		assert.True(t, rolledBack, "配额不足时回滚到保存点，本批设备不写入")
		assert.Equal(t, []string{"finish"}, out.calls)
		assert.Equal(t, biz.TaskFailed, out.to)
		var xe *errorx.Error
		require.ErrorAs(t, out.err, &xe)
		assert.Equal(t, errorx.ReasonQuotaExceeded, xe.Reason())
		assert.Equal(t, biz.QuotaDevicesPerTenant, xe.Metadata()["quota"])
		assert.Equal(t, biz.ImportResult{TotalRows: 10, FailedCount: 2}, out.importResult(t))
		assert.Equal(t, 20, out.progress)
	})

	t.Run("no_pending_rows", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		out := &outcome{}
		require.NoError(t, e.uc.ApplyImportBatch(context.Background(), running(10, 10, 0), &biz.ImportBatch{}, out))
		assert.Equal(t, []string{"finish"}, out.calls)
		assert.Equal(t, biz.TaskSucceeded, out.to)
		assert.Equal(t, biz.ImportResult{TotalRows: 10, CreatedCount: 10}, out.importResult(t))
		assert.Equal(t, 99, out.progress)
	})

	t.Run("insert_error", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		b := batchOf(1, 1)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(false, nil)
		var rolledBack bool
		savepoint(e, &rolledBack)
		e.devices.EXPECT().InsertDevices(gomock.Any(), b.Devices, b.Sealed).Return(nil, errBoom)
		out := &outcome{}
		require.ErrorIs(t, e.uc.ApplyImportBatch(context.Background(), running(10, 0, 0), b, out), errBoom)
		assert.Empty(t, out.calls)
	})
}

// TestImportFinalStep 覆盖收尾：按暂存行重新统计（pending 行计为 NOT_PROCESSED 并计入失败数），写出两个明细文件，事务内把
// pending 行置为失败后写入最终结果；没有对应行的文件不写。
func TestImportFinalStep(t *testing.T) {
	t.Parallel()
	dev := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000e1")
	tests := []struct {
		name          string
		rows          []biz.ImportRow
		want          biz.ImportResult
		failures, res bool
	}{
		{
			name: "canceled_with_pending",
			rows: []biz.ImportRow{
				{RowNumber: 1, DeviceName: "dev-0001", Status: biz.ImportRowCreated, DeviceID: dev},
				{
					RowNumber: 2, DeviceName: "=bad", Status: biz.ImportRowInvalid, Reason: biz.RowReasonInvalid,
					Detail: "deviceName: invalid_device_name",
				},
				{RowNumber: 3, DeviceName: "dev-0003", Status: biz.ImportRowFailed, Reason: biz.RowReasonQuota},
				{RowNumber: 4, DeviceName: "dev-0004", Status: biz.ImportRowPending},
			},
			want:     biz.ImportResult{TotalRows: 4, CreatedCount: 1, FailedCount: 3},
			failures: true, res: true,
		},
		{
			name: "all_created",
			rows: []biz.ImportRow{{RowNumber: 1, DeviceName: "dev-0001", Status: biz.ImportRowCreated, DeviceID: dev}},
			want: biz.ImportResult{TotalRows: 1, CreatedCount: 1}, res: true,
		},
		{name: "no_rows", want: biz.ImportResult{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			task := importTask(biz.TaskRunning)
			e.rows.EXPECT().Rows(gomock.Any(), testTenant, taskID).Return(tt.rows, nil)
			written := map[biz.TaskFileName]string{}
			e.objects.EXPECT().PutImportFile(gomock.Any(), testTenant, taskID, gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, _, _ uuid.UUID, file biz.TaskFileName, data []byte) (string, error) {
					written[file] = string(data)
					return "k/" + string(file), nil
				}).AnyTimes()
			f, err := e.uc.PrepareImportFinal(context.Background(), task)
			require.NoError(t, err)
			assert.Equal(t, tt.failures, written[biz.TaskFileFailures] != "")
			assert.Equal(t, tt.res, written[biz.TaskFileResult] != "")
			if tt.failures {
				assert.Contains(t, written[biz.TaskFileFailures], "4,dev-0004,NOT_PROCESSED,")
				assert.Contains(t, written[biz.TaskFileFailures], "2,'=bad,INVALID_ARGUMENT,deviceName: invalid_device_name")
				assert.Equal(t, &biz.TaskFile{Key: "k/failures", SizeBytes: int64(len(written[biz.TaskFileFailures]))},
					f.Result.FailureFile)
			}
			e.rows.EXPECT().FailPending(gomock.Any(), testTenant, taskID, biz.RowReasonNotProcessed, "").Return(1, nil)
			out := &outcome{}
			require.NoError(t, e.uc.ApplyImportFinal(context.Background(), task, f, out))
			assert.Equal(t, []string{"succeed"}, out.calls)
			got := out.importResult(t)
			got.FailureFile, got.ResultFile = nil, nil
			assert.Equal(t, tt.want, got)
		})
	}

	t.Run("put_error", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		e.rows.EXPECT().Rows(gomock.Any(), testTenant, taskID).Return([]biz.ImportRow{
			{RowNumber: 1, DeviceName: "dev-0001", Status: biz.ImportRowPending},
		}, nil)
		e.objects.EXPECT().PutImportFile(gomock.Any(), testTenant, taskID, biz.TaskFileFailures, gomock.Any()).
			Return("", biz.ErrUnavailable)
		_, err := e.uc.PrepareImportFinal(context.Background(), importTask(biz.TaskRunning))
		assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err))
	})
}

func TestDeleteImportSource(t *testing.T) {
	t.Parallel()
	e := newTaskEnv(t)
	e.objects.EXPECT().DeleteUpload(gomock.Any(), testTenant, uploadID).DoAndReturn(
		func(ctx context.Context, _, _ uuid.UUID) error {
			dl, ok := ctx.Deadline()
			require.True(t, ok, "源文件删除须带独立超时，避免 S3 挂起耗尽 HandlerTimeout")
			assert.LessOrEqual(t, time.Until(dl), 5*time.Second+time.Second)
			return nil
		})
	require.NoError(t, e.uc.DeleteImportSource(context.Background(), importTask(biz.TaskRunning)))
}

// TestCancelTask 覆盖取消（第 6.8、6.10 节）：排队中连续取消两次，第二次成功且没有第二条审计；运行中连续取消两次只有一条审计；
// 收尾中目标为取消时返回当前任务，目标为成功或失败时返回 DEVICE_TASK_FINISHED，都没有审计；已结束的任务返回
// DEVICE_TASK_FINISHED；看不到的任务返回 *_TASK_NOT_FOUND。
func TestCancelTask(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		task     func() *biz.Task
		ctx      context.Context
		times    int
		audits   int
		state    biz.TaskState
		reason   string
		metaWant string
	}{
		{
			name: "queued_twice", task: func() *biz.Task { return importTask(biz.TaskQueued) }, times: 2, audits: 1,
			state: biz.TaskCanceled,
		},
		{
			name: "running_twice", task: func() *biz.Task { return importTask(biz.TaskRunning) }, times: 2, audits: 1,
			state: biz.TaskRunning,
		},
		{name: "finishing_to_canceled", task: func() *biz.Task {
			t := importTask(biz.TaskRunning)
			t.PendingState, t.CancelRequested = biz.TaskCanceled, true
			return t
		}, times: 1, state: biz.TaskRunning},
		{name: "finishing_to_failed", task: func() *biz.Task {
			t := importTask(biz.TaskRunning)
			t.PendingState = biz.TaskFailed
			return t
		}, times: 1, reason: "DEVICE_TASK_FINISHED", metaWant: "STATE_FAILED"},
		{name: "finishing_to_succeeded", task: func() *biz.Task {
			t := importTask(biz.TaskRunning)
			t.PendingState = biz.TaskSucceeded
			return t
		}, times: 1, reason: "DEVICE_TASK_FINISHED", metaWant: "STATE_SUCCEEDED"},
		{
			name: "succeeded", task: func() *biz.Task { return importTask(biz.TaskSucceeded) }, times: 1,
			reason: "DEVICE_TASK_FINISHED", metaWant: "STATE_SUCCEEDED",
		},
		{
			name: "canceled", task: func() *biz.Task { return importTask(biz.TaskCanceled) }, times: 1,
			state: biz.TaskCanceled,
		},
		{name: "invisible_to_low_scope", task: func() *biz.Task {
			t := importTask(biz.TaskQueued)
			t.CreatedBy = otherUser
			return t
		}, ctx: userCtx(principal.ScopeOrg, deptA), times: 1, reason: "DEVICE_IMPORT_TASK_NOT_FOUND"},
		{name: "visible_to_all_scope", task: func() *biz.Task {
			t := importTask(biz.TaskQueued)
			t.CreatedBy = otherUser
			return t
		}, times: 1, audits: 1, state: biz.TaskCanceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			e.store.put(tt.task())
			var audits []biz.AuditEntry
			e.captureAudit(&audits)
			ctx := tt.ctx
			if ctx == nil {
				ctx = adminCtx()
			}
			for range tt.times {
				got, err := e.uc.CancelTask(ctx, biz.TaskKindImport, testTenant, taskID)
				if tt.reason != "" {
					var xe *errorx.Error
					require.ErrorAs(t, err, &xe)
					assert.Equal(t, tt.reason, xe.Reason())
					if tt.metaWant != "" {
						assert.Equal(t, tt.metaWant, xe.Metadata()["state"])
					}
					continue
				}
				require.NoError(t, err)
				assert.Equal(t, tt.state, got.State)
			}
			assert.Len(t, audits, tt.audits)
			for _, a := range audits {
				assert.Equal(t, "device_import_task.canceled", a.Entity+"."+a.Action)
			}
			if tt.reason == "" {
				assert.Equal(t, tt.times, e.store.committed, "提交后触发一次事务外钩子")
			}
		})
	}
}

// TestTaskVisibility 覆盖读取与列表的可见性：全部数据范围可见租户内全部任务；其他范围只可见自己创建的任务。
func TestTaskVisibility(t *testing.T) {
	t.Parallel()
	e := newTaskEnv(t)
	mine := importTask(biz.TaskSucceeded)
	others := importTask(biz.TaskSucceeded)
	others.ID, others.CreatedBy = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000c2"), otherUser
	e.store.put(mine)
	e.store.put(others)

	low := userCtx(principal.ScopeSelf)
	_, err := e.uc.GetTask(low, biz.TaskKindImport, testTenant, others.ID)
	assert.Equal(t, "DEVICE_IMPORT_TASK_NOT_FOUND", reasonOf(err))
	_, err = e.uc.GetTask(low, biz.TaskKindExport, testTenant, mine.ID)
	assert.Equal(t, "DEVICE_EXPORT_TASK_NOT_FOUND", reasonOf(err), "种类不符按不存在处理")
	got, err := e.uc.GetTask(low, biz.TaskKindImport, testTenant, mine.ID)
	require.NoError(t, err)
	assert.Equal(t, mine.ID, got.ID)
	_, err = e.uc.GetTask(adminCtx(), biz.TaskKindImport, testTenant, others.ID)
	require.NoError(t, err)

	page := listing.Page{Limit: 21}
	list, err := e.uc.ListTasks(low, biz.TaskKindImport, testTenant, nil, page)
	require.NoError(t, err)
	assert.Equal(t, int64(1), list.Total)
	all, err := e.uc.ListTasks(adminCtx(), biz.TaskKindImport, testTenant, nil, page)
	require.NoError(t, err)
	assert.Equal(t, int64(2), all.Total)
	assert.Equal(t, []string{testUser, ""}, []string{e.store.lists[0].Creator, e.store.lists[1].Creator})
	assert.Equal(t, []string{"ro", "ro", "ro", "ro", "snapshot", "snapshot"}, e.txCalls)
}

// TestDownloadURL 覆盖签发下载地址：未结束（not_ready）、没有该文件（absent）、已过期（expired）返回
// DEVICE_TASK_FILE_UNAVAILABLE；可下载时签发并写审计（不含 URL）。
func TestDownloadURL(t *testing.T) {
	t.Parallel()
	end := testNow.Add(-time.Hour)
	finished := func(res biz.ImportResult) func() *biz.Task {
		return func() *biz.Task {
			t := withResult(importTask(biz.TaskSucceeded), res)
			t.EndTime = &end
			return t
		}
	}
	file := &biz.TaskFile{Key: testTenant.String() + "/device/imports/x/result.csv", SizeBytes: 9}
	tests := []struct {
		name    string
		task    func() *biz.Task
		file    biz.TaskFileName
		advance time.Duration
		rule    string
	}{
		{
			name: "not_ready", task: func() *biz.Task { return importTask(biz.TaskRunning) }, file: biz.TaskFileResult,
			rule: biz.FileRuleNotReady,
		},
		{name: "absent", task: finished(biz.ImportResult{}), file: biz.TaskFileResult, rule: biz.FileRuleAbsent},
		{
			name: "wrong_kind_file", task: finished(biz.ImportResult{ResultFile: file}), file: biz.TaskFileDevices,
			rule: biz.FileRuleAbsent,
		},
		{
			name: "expired", task: finished(biz.ImportResult{ResultFile: file}), file: biz.TaskFileResult,
			advance: biz.TaskFileLifetime, rule: biz.FileRuleExpired,
		},
		{name: "ok", task: finished(biz.ImportResult{ResultFile: file}), file: biz.TaskFileResult},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			e.store.put(tt.task())
			e.clock.Advance(tt.advance)
			var audits []biz.AuditEntry
			if tt.rule == "" {
				e.objects.EXPECT().PresignDownload(gomock.Any(), testTenant, file.Key, 15*time.Minute).
					Return(biz.PresignedURL{URL: "https://s3/get", Expires: testNow.Add(15 * time.Minute)}, nil)
				e.captureAudit(&audits)
			}
			g, err := e.uc.DownloadURL(adminCtx(), biz.TaskKindImport, testTenant, taskID, tt.file)
			if tt.rule != "" {
				var xe *errorx.Error
				require.ErrorAs(t, err, &xe)
				assert.Equal(t, "DEVICE_TASK_FILE_UNAVAILABLE", xe.Reason())
				assert.Equal(t, map[string]string{"file": string(tt.file), "rule": tt.rule}, xe.Metadata())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "https://s3/get", g.URL.URL)
			assert.Equal(t, []string{"device_import_task.download_url_generated"}, actions(audits))
			assert.Equal(t, &biz.TaskDownloadAudit{File: biz.TaskFileResult, ExpireTime: testNow.Add(15 * time.Minute)},
				audits[0].New)
			expire, expired := e.uc.FileExpiry(e.store.get(taskID))
			assert.Equal(t, end.Add(biz.TaskFileLifetime), expire)
			assert.False(t, expired)
		})
	}
}

func TestAuditCleanup(t *testing.T) {
	t.Parallel()
	e := newTaskEnv(t)
	var audits []biz.AuditEntry
	e.captureAudit(&audits)
	require.NoError(t, e.uc.AuditCleanup(context.Background(), 3, 1))
	require.Len(t, audits, 1)
	a := audits[0]
	assert.Equal(t, biz.PlatformTenantID, a.TenantID)
	assert.Equal(t, "device_task.cleaned", a.Entity+"."+a.Action)
	assert.Equal(t, &biz.TaskCleanupAudit{Deleted: 3, Failed: 1}, a.New)
	require.NotNil(t, a.Actor)
	assert.Equal(t, principal.TypeService, a.Actor.Type)
}

func TestTaskStateNames(t *testing.T) {
	t.Parallel()
	names := make([]string, 0, len(biz.TaskStates)+1)
	for _, s := range append(slices.Clone(biz.TaskStates), "bogus") {
		names = append(names, s.APIName())
	}
	assert.Equal(t, []string{
		"STATE_QUEUED", "STATE_RUNNING", "STATE_SUCCEEDED", "STATE_FAILED", "STATE_CANCELED", "STATE_UNSPECIFIED",
	}, names)
	assert.False(t, biz.TaskRunning.Terminal())
	assert.True(t, biz.TaskCanceled.Terminal())
}
