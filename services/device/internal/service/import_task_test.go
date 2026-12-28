package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/encoding/protojson"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// 导入导出任务服务的单测（第 17 节 service 层）：追加的设备权限码、请求转换与错误映射、任务资源的转换（结果文件的过期判定、
// 只在失败时给出 error）、列表的过滤与分页、下载文件枚举与审计值编码。业务规则由 biz 单测覆盖。

var (
	svcTaskID   = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000c1")
	svcUploadID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")
	svcProduct  = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000f1")
	svcUser     = "user:0193a1b2-0000-7000-8000-000000000101"
)

// denyPerms 拒绝 denied 中的权限码，并记录每次校验的权限码。
type denyPerms struct {
	denied  map[string]bool
	checked []string
}

func (p *denyPerms) Authorize(_ context.Context, _ *principal.Principal, permission string) error {
	p.checked = append(p.checked, permission)
	if p.denied[permission] {
		return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "缺少权限 "+permission)
	}
	return nil
}

// taskSvcEnv 是任务服务的测试环境：真实用例 + mock 端口。
type taskSvcEnv struct {
	tasks    *mock.MockTaskStore
	usage    *mock.MockTaskUsageRepo
	objects  *mock.MockTaskObjects
	refs     *mock.MockFilterRefRepo
	products *mock.MockProductCatalog
	auditor  *mock.MockAuditor
	perms    *denyPerms
	uc       *biz.TaskUsecase
	imports  *DeviceImportTaskService
	exports  *DeviceExportTaskService
}

func newTaskSvcEnv(t *testing.T) *taskSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &taskSvcEnv{
		tasks: mock.NewMockTaskStore(ctrl), usage: mock.NewMockTaskUsageRepo(ctrl), objects: mock.NewMockTaskObjects(ctrl),
		refs: mock.NewMockFilterRefRepo(ctrl), products: mock.NewMockProductCatalog(ctrl),
		auditor: mock.NewMockAuditor(ctrl), perms: &denyPerms{denied: map[string]bool{}},
	}
	rules := biz.NewDeviceUsecase(biz.DeviceDeps{Products: e.products, Scope: passScope{}, Metrics: nopMetrics{}})
	e.uc = biz.NewTaskUsecase(biz.TaskDeps{
		Journal: &scopeRecorder{},
		Tx:      directTx{}, Tasks: e.tasks, Usage: e.usage, Objects: e.objects, FilterRefs: e.refs, Auditor: e.auditor,
		Scope: passScope{}, Clock: clock.NewFake(convNow), IDs: &seqIDs{}, BatchLimiter: noLimit{}, Metrics: nopMetrics{},
		Rules: rules,
		Limits: biz.TaskLimits{
			ActiveTasks: 5, UploadsPerDay: 50, ExportsPerDay: 20, ImportMaxRows: 100, ImportMaxBytes: 1 << 20,
			ExportMaxRows: 100, DevicesPerTenant: 100, URLTTL: 15 * time.Minute,
		},
	})
	pager, err := pagination.NewPager(strings.Repeat("k", 32), "", pagination.WithPageSizeLimits(20, 100))
	require.NoError(t, err)
	e.imports = NewDeviceImportTaskService(e.uc, pager, e.perms)
	e.exports = NewDeviceExportTaskService(e.uc, pager, e.perms)
	return e
}

// svcImportTask 返回 svcUser 创建的导入任务。
func svcImportTask(state biz.TaskState, res biz.ImportResult) *biz.Task {
	params, err := json.Marshal(biz.ImportParams{
		ProductID: svcProduct, ProductKey: "a1B2c3D4e5F", DepartmentID: convOrg, UploadID: svcUploadID,
	})
	if err != nil {
		panic(err)
	}
	result, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return &biz.Task{
		ID: svcTaskID, TenantID: convTenant, Kind: biz.TaskKindImport, State: state, Params: params, Result: result,
		CreatedBy: svcUser, CreatedAt: convNow.Add(-time.Hour),
	}
}

// svcExportTask 返回 svcUser 创建的导出任务。
func svcExportTask(state biz.TaskState, res biz.ExportResult) *biz.Task {
	params, err := json.Marshal(biz.ExportParams{Filter: `device_name = "dev-*"`, DataScope: principal.ScopeAll})
	if err != nil {
		panic(err)
	}
	result, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return &biz.Task{
		ID: svcTaskID, TenantID: convTenant, Kind: biz.TaskKindExport, State: state, Params: params, Result: result,
		CreatedBy: svcUser, CreatedAt: convNow.Add(-time.Hour),
	}
}

// TestTaskDevicePermissions 覆盖任务方法追加的设备权限码（D18）：只有任务权限码、没有设备权限码时，签发上传地址与创建导入
// 任务（device:device:create）、创建导出任务与签发导出下载地址（device:device:read）返回 PERMISSION_DENIED，且不触达用例；
// 读取、列表、取消与导入下载只需要任务权限码。
func TestTaskDevicePermissions(t *testing.T) {
	t.Parallel()
	e := newTaskSvcEnv(t)
	e.perms.denied = map[string]bool{permDeviceCreate: true, permDeviceRead: true}
	ctx := svcCtx(principal.ScopeAll)
	name := biz.TaskResourceName(biz.TaskKindExport, svcTaskID)
	calls := map[string]error{}
	_, calls["upload"] = e.imports.GenerateDeviceImportUploadUrl(ctx,
		&devicev1.GenerateDeviceImportUploadUrlRequest{ContentLengthBytes: 10})
	_, calls["create_import"] = e.imports.CreateDeviceImportTask(ctx, &devicev1.CreateDeviceImportTaskRequest{
		DeviceImportTask: &devicev1.DeviceImportTask{Product: "products/" + svcProduct.String()},
	})
	_, calls["create_export"] = e.exports.CreateDeviceExportTask(ctx, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{},
	})
	_, calls["download_export"] = e.exports.GenerateDeviceExportTaskDownloadUrl(ctx,
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: name})
	for op, err := range calls {
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), op)
	}
	assert.Equal(t, []string{permDeviceCreate, permDeviceCreate, permDeviceRead, permDeviceRead}, e.perms.checked)

	// 只需要任务权限码的方法不追加校验
	e.perms.checked = nil
	e.tasks.EXPECT().Get(gomock.Any(), biz.TaskKindExport, convTenant, svcTaskID).
		Return(svcExportTask(biz.TaskRunning, biz.ExportResult{}), nil)
	_, err := e.exports.GetDeviceExportTask(ctx, &devicev1.GetDeviceExportTaskRequest{Name: name})
	require.NoError(t, err)
	assert.Empty(t, e.perms.checked)

	_, err = e.imports.GetDeviceImportTask(context.Background(), &devicev1.GetDeviceImportTaskRequest{Name: name})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), "缺少主体")
	_, err = e.imports.GenerateDeviceImportUploadUrl(context.Background(),
		&devicev1.GenerateDeviceImportUploadUrlRequest{ContentLengthBytes: 10})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

// TestCreateDeviceImportTaskConvert 覆盖创建导入任务的请求转换与响应：资源名格式错误按不存在映射；上传 ID 非 UUID 为
// DEVICE_IMPORT_FILE_INVALID；成功时返回 QUEUED 的任务（产品、部门、上传 ID 与创建者）。
func TestCreateDeviceImportTaskConvert(t *testing.T) {
	t.Parallel()
	e := newTaskSvcEnv(t)
	ctx := svcCtx(principal.ScopeAll)
	create := func(product, dept, upload string) (*devicev1.DeviceImportTask, error) {
		return e.imports.CreateDeviceImportTask(ctx, &devicev1.CreateDeviceImportTaskRequest{
			DeviceImportTask: &devicev1.DeviceImportTask{Product: product, Department: dept, UploadId: upload},
		})
	}
	_, err := create("products/x", "", svcUploadID.String())
	assert.Equal(t, biz.ErrDeviceProductNotFound.Reason(), errorx.ReasonOf(err))
	_, err = create("products/"+svcProduct.String(), "departments/x", svcUploadID.String())
	assert.Equal(t, biz.ErrDeviceDepartmentInvalid.Reason(), errorx.ReasonOf(err))
	_, err = create("products/"+svcProduct.String(), "", "x")
	assert.Equal(t, biz.ErrDeviceImportFileInvalid.Reason(), errorx.ReasonOf(err))

	e.products.EXPECT().Product(gomock.Any(), convTenant, svcProduct).Return(biz.Product{
		TenantID: convTenant, ID: svcProduct, ProductKey: "a1B2c3D4e5F", NodeType: biz.NodeTypeDirect, Revision: 1,
	}, nil)
	e.objects.EXPECT().StatUpload(gomock.Any(), convTenant, svcUploadID).Return(biz.UploadInfo{Size: 10, Creator: svcUser}, nil)
	e.tasks.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, t *biz.Task) error {
		t.State, t.CreatedAt = biz.TaskQueued, convNow
		return nil
	})
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	e.usage.EXPECT().AddActiveTask(gomock.Any(), convTenant, 5).Return(nil)
	got, err := create("products/"+svcProduct.String(), "", svcUploadID.String())
	require.NoError(t, err)
	assert.Equal(t, devicev1.DeviceImportTask_STATE_QUEUED, got.GetState())
	assert.Equal(t, "products/"+svcProduct.String(), got.GetProduct())
	assert.Empty(t, got.GetDepartment())
	assert.Equal(t, svcUploadID.String(), got.GetUploadId())
	assert.Equal(t, svcUser, got.GetCreator())
	assert.True(t, strings.HasPrefix(got.GetName(), biz.ImportTaskCollection+"/"))
	assert.Nil(t, got.GetResult().GetFailureFile())
	assert.Nil(t, got.GetStartTime())
}

// TestImportTaskToProto 覆盖任务资源的转换：计数、结果文件的过期时间与是否过期（按结束时间 + 生命周期判定）、error 只在
// STATE_FAILED 时给出、取消标记与部门。
func TestImportTaskToProto(t *testing.T) {
	t.Parallel()
	end := convNow.Add(-8 * 24 * time.Hour)
	start := end.Add(-time.Minute)
	failed := svcImportTask(biz.TaskFailed, biz.ImportResult{
		TotalRows: 3, CreatedCount: 1, FailedCount: 2, FailureFile: &biz.TaskFile{Key: "f", SizeBytes: 9},
		ResultFile: &biz.TaskFile{Key: "r", SizeBytes: 4},
	})
	failed.StartTime, failed.EndTime = &start, &end
	raw, err := protojson.Marshal(grpcx.ToStatus(biz.QuotaExceeded(biz.QuotaDevicesPerTenant), "device.iot", nil,
		nil).Proto())
	require.NoError(t, err)
	failed.ErrorStatus = raw
	expiry := func(t *biz.Task) (time.Time, bool) {
		e := t.EndTime.Add(biz.TaskFileLifetime)
		return e, !convNow.Before(e)
	}
	got, err := importTaskToProto(failed, expiry)
	require.NoError(t, err)
	assert.Equal(t, devicev1.DeviceImportTask_STATE_FAILED, got.GetState())
	assert.Equal(t, "departments/"+convOrg.String(), got.GetDepartment())
	assert.Equal(t, int32(3), got.GetResult().GetTotalRows())
	assert.Equal(t, int32(2), got.GetResult().GetFailedCount())
	assert.Equal(t, int64(9), got.GetResult().GetFailureFile().GetSizeBytes())
	assert.True(t, got.GetResult().GetFailureFile().GetExpired(), "结束超过 7 天的文件已过期")
	assert.Equal(t, end.Add(biz.TaskFileLifetime), got.GetResult().GetResultFile().GetExpireTime().AsTime())
	assert.Equal(t, start, got.GetStartTime().AsTime())
	require.NotNil(t, got.GetError())
	assert.Equal(t, int32(8), got.GetError().GetCode(), "RESOURCE_EXHAUSTED")

	canceled := svcImportTask(biz.TaskCanceled, biz.ImportResult{})
	canceled.ErrorStatus, canceled.CancelRequested = raw, true
	got, err = importTaskToProto(canceled, expiry)
	require.NoError(t, err)
	assert.Nil(t, got.GetError(), "error 只在失败时给出")
	assert.True(t, got.GetCancelRequested())

	bad := svcImportTask(biz.TaskFailed, biz.ImportResult{})
	bad.ErrorStatus = []byte(`{`)
	_, err = importTaskToProto(bad, expiry)
	require.Error(t, err)
	bad = svcImportTask(biz.TaskRunning, biz.ImportResult{})
	bad.Params = []byte(`{`)
	_, err = importTaskToProto(bad, expiry)
	require.Error(t, err)
	bad = svcImportTask(biz.TaskRunning, biz.ImportResult{})
	bad.Result = []byte(`{`)
	_, err = importTaskToProto(bad, expiry)
	require.Error(t, err)
	bad = svcExportTask(biz.TaskRunning, biz.ExportResult{})
	bad.Params = []byte(`{`)
	_, err = exportTaskToProto(bad, expiry)
	require.Error(t, err)
}

// TestListDeviceTasks 覆盖任务列表：过滤字段不合法返回 INVALID_ARGUMENT；可见性与分页在用例中，响应带总数与下一页令牌。
func TestListDeviceTasks(t *testing.T) {
	t.Parallel()
	e := newTaskSvcEnv(t)
	ctx := svcCtx(principal.ScopeSelf)
	_, err := e.imports.ListDeviceImportTasks(ctx, &devicev1.ListDeviceImportTasksRequest{Filter: `bogus = 1`})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.exports.ListDeviceExportTasks(ctx, &devicev1.ListDeviceExportTasksRequest{PageToken: "x"})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	e.tasks.EXPECT().List(gomock.Any(), biz.TaskKindImport, convTenant, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ biz.TaskKind, _ uuid.UUID, q biz.TaskListQuery) ([]*biz.Task, error) {
			assert.Equal(t, svcUser, q.Creator, "非全部范围只列出自己创建的任务")
			assert.Equal(t, listing.Page{Limit: 2}, q.Page)
			require.Len(t, q.Filter, 1)
			return []*biz.Task{svcImportTask(biz.TaskQueued, biz.ImportResult{}), svcImportTask(biz.TaskQueued,
				biz.ImportResult{})}, nil
		})
	e.tasks.EXPECT().Count(gomock.Any(), biz.TaskKindImport, convTenant, gomock.Any()).Return(int64(5), nil)
	resp, err := e.imports.ListDeviceImportTasks(ctx, &devicev1.ListDeviceImportTasksRequest{
		PageSize: 1, Filter: `state = STATE_QUEUED`,
	})
	require.NoError(t, err)
	assert.Len(t, resp.GetDeviceImportTasks(), 1)
	assert.Equal(t, int32(5), resp.GetTotalSize())
	assert.NotEmpty(t, resp.GetNextPageToken())

	e.tasks.EXPECT().List(gomock.Any(), biz.TaskKindExport, convTenant, gomock.Any()).
		Return([]*biz.Task{svcExportTask(biz.TaskSucceeded, biz.ExportResult{RowCount: 2})}, nil)
	e.tasks.EXPECT().Count(gomock.Any(), biz.TaskKindExport, convTenant, gomock.Any()).Return(int64(1), nil)
	er, err := e.exports.ListDeviceExportTasks(ctx, &devicev1.ListDeviceExportTasksRequest{})
	require.NoError(t, err)
	require.Len(t, er.GetDeviceExportTasks(), 1)
	assert.Equal(t, int32(2), er.GetDeviceExportTasks()[0].GetResult().GetRowCount())
	assert.Equal(t, `device_name = "dev-*"`, er.GetDeviceExportTasks()[0].GetFilter())
	assert.Empty(t, er.GetNextPageToken())
}

// TestTaskCancelAndDownload 覆盖取消与签发下载地址：资源名格式错误按不存在映射；FILE_UNSPECIFIED 为 INVALID_ARGUMENT；
// 签发成功时返回 URL 与过期时间。
func TestTaskCancelAndDownload(t *testing.T) {
	t.Parallel()
	e := newTaskSvcEnv(t)
	ctx := svcCtx(principal.ScopeAll)
	_, err := e.imports.CancelDeviceImportTask(ctx, &devicev1.CancelDeviceImportTaskRequest{Name: "deviceImportTasks/x"})
	assert.Equal(t, biz.ErrDeviceImportTaskNotFound.Reason(), errorx.ReasonOf(err))
	_, err = e.exports.CancelDeviceExportTask(ctx, &devicev1.CancelDeviceExportTaskRequest{Name: "deviceExportTasks/x"})
	assert.Equal(t, biz.ErrDeviceExportTaskNotFound.Reason(), errorx.ReasonOf(err))
	importName := biz.TaskResourceName(biz.TaskKindImport, svcTaskID)
	_, err = e.imports.GenerateDeviceImportTaskDownloadUrl(ctx, &devicev1.GenerateDeviceImportTaskDownloadUrlRequest{
		Name: importName,
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	running := svcImportTask(biz.TaskRunning, biz.ImportResult{})
	canceled := svcImportTask(biz.TaskRunning, biz.ImportResult{})
	canceled.CancelRequested = true
	e.tasks.EXPECT().Get(gomock.Any(), biz.TaskKindImport, convTenant, svcTaskID).Return(running, nil)
	e.tasks.EXPECT().RequestCancel(gomock.Any(), biz.TaskKindImport, convTenant, svcTaskID, gomock.Any()).
		Return(canceled, false, func(context.Context) {}, nil)
	got, err := e.imports.CancelDeviceImportTask(ctx, &devicev1.CancelDeviceImportTaskRequest{Name: importName})
	require.NoError(t, err)
	assert.True(t, got.GetCancelRequested())

	end := convNow.Add(-time.Hour)
	done := svcExportTask(biz.TaskSucceeded, biz.ExportResult{RowCount: 1, File: &biz.TaskFile{Key: "k", SizeBytes: 3}})
	done.EndTime = &end
	exportName := biz.TaskResourceName(biz.TaskKindExport, svcTaskID)
	e.tasks.EXPECT().Get(gomock.Any(), biz.TaskKindExport, convTenant, svcTaskID).Return(done, nil).Times(2)
	e.objects.EXPECT().PresignDownload(gomock.Any(), convTenant, "k", 15*time.Minute).
		Return(biz.PresignedURL{URL: "https://s3/get", Expires: convNow.Add(15 * time.Minute)}, nil)
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	g, err := e.exports.GenerateDeviceExportTaskDownloadUrl(ctx,
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: exportName})
	require.NoError(t, err)
	assert.Equal(t, "https://s3/get", g.GetDownloadUrl())
	assert.Equal(t, convNow.Add(15*time.Minute), g.GetExpireTime().AsTime())
	e.tasks.EXPECT().RequestCancel(gomock.Any(), biz.TaskKindExport, convTenant, svcTaskID, gomock.Any()).
		Return(nil, false, nil, biz.TaskFinished(biz.TaskSucceeded))
	_, err = e.exports.CancelDeviceExportTask(ctx, &devicev1.CancelDeviceExportTaskRequest{Name: exportName})
	assert.Equal(t, biz.ErrDeviceTaskFinished.Reason(), errorx.ReasonOf(err))

	e.tasks.EXPECT().Get(gomock.Any(), biz.TaskKindImport, convTenant, svcTaskID).
		Return(svcImportTask(biz.TaskSucceeded, biz.ImportResult{}), nil)
	_, err = e.imports.GenerateDeviceImportTaskDownloadUrl(ctx, &devicev1.GenerateDeviceImportTaskDownloadUrlRequest{
		Name: importName, File: devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_RESULT,
	})
	assert.Equal(t, biz.ErrDeviceTaskFileUnavailable.Reason(), errorx.ReasonOf(err))
}

// TestCreateDeviceExportTaskFilterError 覆盖导出条件的错误映射：被拒的 DSL 映射为 field.filter（"<rule> at <pos>"）。
func TestCreateDeviceExportTaskFilterError(t *testing.T) {
	t.Parallel()
	e := newTaskSvcEnv(t)
	_, err := e.exports.CreateDeviceExportTask(svcCtx(principal.ScopeAll), &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{Filter: `bogus = "x"`},
	})
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, errorx.ReasonInvalidArgument, xe.Reason())
	assert.Equal(t, "unknown_field at 0", xe.Metadata()["field.filter"])
}

// TestRegisterTaskAudit 覆盖审计值的编码：任务按种类转为资源消息，上传、下载与清理的摘要不含 URL。
func TestRegisterTaskAudit(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("audit")
	RegisterTaskAudit(c, func(*biz.Task) (time.Time, bool) { return time.Time{}, false })
	for _, tt := range []struct {
		in   any
		want string
	}{
		{svcImportTask(biz.TaskQueued, biz.ImportResult{}), "DeviceImportTask"},
		{svcExportTask(biz.TaskQueued, biz.ExportResult{}), "DeviceExportTask"},
		{&biz.ImportUploadAudit{UploadID: svcUploadID, ContentLength: 3, ExpireTime: convNow}, "DeviceImportUploadAuditSummary"},
		{&biz.TaskDownloadAudit{File: biz.TaskFileDevices, ExpireTime: convNow}, "DeviceTaskDownloadAuditSummary"},
		{&biz.TaskCleanupAudit{Deleted: 2, Failed: 1}, "DeviceTaskCleanupAuditSummary"},
	} {
		msg, err := c.Encode(tt.in)
		require.NoError(t, err)
		assert.Equal(t, tt.want, string(msg.ProtoReflect().Descriptor().Name()))
		raw, err := protojson.Marshal(msg)
		require.NoError(t, err)
		assert.NotContains(t, string(raw), "http", "审计值不含 URL")
	}
	msg, err := c.Encode(&biz.TaskCleanupAudit{Deleted: 2, Failed: 1})
	require.NoError(t, err)
	assert.Equal(t, int32(1), msg.(*devicev1.DeviceTaskCleanupAuditSummary).GetFailedCount())
	assert.Equal(t, int32(5), count32(int64(5)))
	assert.Equal(t, int32(2147483647), count32(int64(1)<<40))
}
