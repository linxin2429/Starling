//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件是导入导出任务（T5）经 gRPC 的模块内装配集成测试（设计第 19 节 T5 行验收）：导入的结果与明细文件、上传签发者、
// 任务可见性与追加的设备权限码、配额不足、导出的范围快照与公式转义、导出上限与慢查询隔离；任务两个 durable 的创建见
// server_integration_test.go 的 expectedDurables。需要控制步骤节奏的用例（取消、收尾、墓碑、杀掉执行者、分片续传）见
// register_task_rig_integration_test.go。

// taskEnv 是任务服务集成测试的环境：运行中的 device（含两个任务执行者）与两个任务服务的客户端。
type taskEnv struct {
	*devEnv
	imports devicev1.DeviceImportTaskServiceClient
	exports devicev1.DeviceExportTaskServiceClient
}

func newTaskEnv(t *testing.T, mutate ...func(c *conf.Config)) *taskEnv {
	t.Helper()
	e := newDevEnv(t, mutate...)
	return &taskEnv{
		devEnv: e, imports: devicev1.NewDeviceImportTaskServiceClient(e.conn),
		exports: devicev1.NewDeviceExportTaskServiceClient(e.conn),
	}
}

// putObject 按预签名 URL 与必须携带的头上传 body。
func putObject(ctx context.Context, t *testing.T, url string, headers map[string]string, body []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	require.NoError(t, err)
	for k, v := range headers {
		if !strings.EqualFold(k, "Content-Length") {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	msg, _ := io.ReadAll(resp.Body)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(msg))
}

// getObject 按预签名 URL 下载对象。
func getObject(ctx context.Context, t *testing.T, url string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	return body
}

// readCSV 解析 CSV（含表头）。
func readCSV(t *testing.T, data []byte) [][]string {
	t.Helper()
	records, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	require.NoError(t, err)
	return records
}

// importFile 返回导入 CSV（表头 deviceName,displayName,tags,longitude,latitude）。
func importFile(rows ...string) []byte {
	return []byte("deviceName,displayName,tags,longitude,latitude\r\n" + strings.Join(rows, "\r\n") + "\r\n")
}

// validRows 返回 n 个合法行（设备名 prefix-00001 起）。
func validRows(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%05d,,,,", prefix, i+1)
	}
	return out
}

// upload 签发上传地址并上传 body，返回 upload_id。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *taskEnv) upload(t *testing.T, ctx context.Context, body []byte) string {
	t.Helper()
	g, err := e.imports.GenerateDeviceImportUploadUrl(ctx, &devicev1.GenerateDeviceImportUploadUrlRequest{
		ContentLengthBytes: int64(len(body)),
	})
	require.NoError(t, err)
	assert.Equal(t, "text/csv", g.GetHeaders()["Content-Type"])
	putObject(ctx, t, g.GetUploadUrl(), g.GetHeaders(), body)
	return g.GetUploadId()
}

// startImport 上传 body 并创建导入任务。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *taskEnv) startImport(t *testing.T, ctx context.Context, product uuid.UUID, body []byte,
) *devicev1.DeviceImportTask {
	t.Helper()
	task, err := e.imports.CreateDeviceImportTask(ctx, &devicev1.CreateDeviceImportTaskRequest{
		DeviceImportTask: &devicev1.DeviceImportTask{
			Product: "products/" + product.String(), UploadId: e.upload(t, ctx, body),
		},
	})
	require.NoError(t, err)
	return task
}

// waitImport 等待导入任务结束。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *taskEnv) waitImport(t *testing.T, ctx context.Context, name string) *devicev1.DeviceImportTask {
	t.Helper()
	var out *devicev1.DeviceImportTask
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		task, err := e.imports.GetDeviceImportTask(ctx, &devicev1.GetDeviceImportTaskRequest{Name: name})
		require.NoError(c, err)
		require.NotNil(c, task.GetEndTime())
		out = task
	}, 2*time.Minute, 50*time.Millisecond, "导入任务未结束")
	return out
}

// waitExport 等待导出任务结束。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *taskEnv) waitExport(t *testing.T, ctx context.Context, name string) *devicev1.DeviceExportTask {
	t.Helper()
	var out *devicev1.DeviceExportTask
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		task, err := e.exports.GetDeviceExportTask(ctx, &devicev1.GetDeviceExportTaskRequest{Name: name})
		require.NoError(c, err)
		require.NotNil(c, task.GetEndTime())
		out = task
	}, 2*time.Minute, 50*time.Millisecond, "导出任务未结束")
	return out
}

// importDownload 签发导入结果文件的下载地址并下载。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *taskEnv) importDownload(t *testing.T, ctx context.Context, name string,
	file devicev1.GenerateDeviceImportTaskDownloadUrlRequest_File,
) [][]string {
	t.Helper()
	g, err := e.imports.GenerateDeviceImportTaskDownloadUrl(ctx, &devicev1.GenerateDeviceImportTaskDownloadUrlRequest{
		Name: name, File: file,
	})
	require.NoError(t, err)
	return readCSV(t, getObject(ctx, t, g.GetDownloadUrl()))
}

// count 返回超级用户执行计数 SQL 的结果。
func (e *taskEnv) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, e.admin.QueryRow(t.Context(), sql, args...).Scan(&n))
	return n
}

// reasons 统计失败明细中每个 reason 的行数。
func reasons(records [][]string) map[string]int {
	out := map[string]int{}
	for _, r := range records[1:] {
		out[r[2]]++
	}
	return out
}

// TestImportTaskFlow 覆盖 G6 的服务内部分：1000 行含文件内重名、与已有设备重名与非法行，结果计数、失败明细与成功明细正确；
// detail 不回显以 = + @ 开头的非法输入；导入的设备 created_by 为任务创建者（SELF 范围的创建者能看到），审计的操作者为创建者、
// request_id 为任务 ID；任务结束后暂存行被删除、活动任务数恢复；导入计入 source=import 的设备创建指标。
func TestImportTaskFlow(t *testing.T) {
	e := newTaskEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	other := e.user(t, tenant, "", principal.ScopeAll)
	for i := range 10 {
		e.create(t, other, product, fmt.Sprintf("exist-%02d", i))
	}
	selfID := idgen.New().String()
	self := e.user(t, tenant, selfID, principal.ScopeSelf)

	rows := validRows("imp", 900)
	rows[0] = `imp-00001,=SUM(A1),region=sh;note=v\=1\;x,121.5,31.2`
	for i := range 10 {
		rows = append(rows, fmt.Sprintf("exist-%02d,,,,", i))
	}
	for i := range 30 {
		rows = append(rows, fmt.Sprintf("imp-%05d,dup,,,", i+1))
	}
	bad := []string{"=1+2", "+abc", "@a", "-a b", "ab"}
	for i := range 20 {
		rows = append(rows, bad[i%len(bad)]+",,,,")
	}
	for i := range 20 {
		rows = append(rows, fmt.Sprintf("tag-%05d,,sys_x=1,,", i))
	}
	for i := range 20 {
		rows = append(rows, fmt.Sprintf("loc-%05d,,,121.5,", i))
	}
	require.Len(t, rows, 1000)

	task := e.startImport(t, self, product, importFile(rows...))
	assert.Equal(t, devicev1.DeviceImportTask_STATE_QUEUED, task.GetState())
	assert.Equal(t, "user:"+selfID, task.GetCreator())
	done := e.waitImport(t, self, task.GetName())
	require.Equal(t, devicev1.DeviceImportTask_STATE_SUCCEEDED, done.GetState(), done.GetError().String())
	res := done.GetResult()
	assert.Equal(t, int32(1000), res.GetTotalRows())
	assert.Equal(t, int32(900), res.GetCreatedCount())
	assert.Equal(t, int32(100), res.GetFailedCount())
	assert.Equal(t, int32(100), done.GetProgressPercent())
	require.NotNil(t, res.GetFailureFile())
	require.NotNil(t, res.GetResultFile())
	assert.False(t, res.GetResultFile().GetExpired())
	assert.WithinDuration(t, done.GetEndTime().AsTime().Add(biz.TaskFileLifetime),
		res.GetResultFile().GetExpireTime().AsTime(), time.Second)

	failures := e.importDownload(t, self, task.GetName(), devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_FAILURES)
	assert.Equal(t, []string{"rowNumber", "deviceName", "reason", "detail"}, failures[0])
	assert.Len(t, failures, 101)
	assert.Equal(t, map[string]int{"DEVICE_NAME_DUPLICATED": 40, "INVALID_ARGUMENT": 60}, reasons(failures))
	for _, r := range failures[1:] {
		for _, in := range bad {
			assert.NotContains(t, r[3], in, "detail 不回显输入值")
		}
		if r[2] == "INVALID_ARGUMENT" && strings.HasPrefix(r[1], "'") {
			assert.Contains(t, "=+@-", r[1][1:2], "失败明细的设备名经公式转义")
		}
	}
	assert.Contains(t, failures[1:], []string{"901", "exist-00", "DEVICE_NAME_DUPLICATED", ""})
	assert.Contains(t, failures[1:], []string{"911", "imp-00001", "DEVICE_NAME_DUPLICATED", "deviceName: duplicated"})
	assert.Contains(t, failures[1:], []string{"961", "tag-00000", "INVALID_ARGUMENT", "tags.sys_x: reserved_key"})
	assert.Contains(t, failures[1:], []string{"981", "loc-00000", "INVALID_ARGUMENT", "location: incomplete"})
	result := e.importDownload(t, self, task.GetName(), devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_RESULT)
	assert.Equal(t, []string{"rowNumber", "deviceName", "device"}, result[0])
	assert.Len(t, result, 901)

	// 导入的设备：created_by 为创建者，SELF 范围的创建者能看到；标签与位置按文件写入
	list, err := e.devices.ListDevices(self, &devicev1.ListDevicesRequest{Filter: `device_name="imp-*"`, PageSize: 1})
	require.NoError(t, err)
	assert.Equal(t, int32(900), list.GetTotalSize())
	first, err := e.devices.ListDevices(self, &devicev1.ListDevicesRequest{Filter: `device_name="imp-00001"`})
	require.NoError(t, err)
	require.Len(t, first.GetDevices(), 1)
	d := first.GetDevices()[0]
	assert.Equal(t, "=SUM(A1)", d.GetDisplayName())
	assert.Equal(t, map[string]string{"region": "sh", "note": "v=1;x"}, d.GetTags())
	assert.InDelta(t, 121.5, d.GetLocation().GetLongitude(), 1e-9)
	assert.Equal(t, "user:"+selfID, e.row(t, d.GetName()).CreatedBy)

	// 审计：操作者为创建者，request_id 为任务 ID；每台设备一条 device.changed
	taskID := strings.TrimPrefix(task.GetName(), biz.ImportTaskCollection+"/")
	payloads, err := e.admin.Query(t.Context(), `SELECT payload FROM mq_outbox WHERE tenant_id = $1
AND subject = 'audit.device.device.created'`, tenant)
	require.NoError(t, err)
	audits, err := pgx.CollectRows(payloads, pgx.RowTo[[]byte])
	require.NoError(t, err)
	byImport := 0
	for _, raw := range audits {
		var rec eventv1.AuditRecord
		require.NoError(t, proto.Unmarshal(raw, &rec))
		if rec.GetActor().GetId() == selfID {
			byImport++
			assert.Equal(t, taskID, rec.GetRequestId())
		}
	}
	assert.Equal(t, 900, byImport)
	assert.Equal(t, 910, e.count(t, `SELECT count(*) FROM mq_outbox WHERE tenant_id = $1
AND subject = 'dom.device.device.changed'`, tenant))
	assert.Equal(t, 0, e.count(t, `SELECT count(*) FROM device_import_row WHERE task_id = $1`, taskID))
	assert.Equal(t, 0, e.count(t, `SELECT active_task_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
	assert.Equal(t, 910, e.count(t, `SELECT device_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
	assert.Equal(t, 0, e.count(t, `SELECT count(*) FROM device_task WHERE id = $1 AND pending_state IS NOT NULL`, taskID))

	_, body := e.adminGet(t, "/metrics")
	for _, series := range []string{
		`iot_device_devices_created_total{source="import"} 900`,
		`iot_device_tasks_total{kind="import",result="succeeded"} 1`,
		`iot_device_tasks_total{kind="export",result="canceled"} 0`,
	} {
		assert.Contains(t, body, series)
	}
	assert.NotContains(t, body, `iot_device_task_file_bytes_total{file="result",kind="import"} 0`)
}

// TestImportTaskUploadRules 覆盖上传与创建的校验：超过大小上限的上传地址被拒；用他人签发的 upload_id、不存在的 upload_id 建任务
// 返回 DEVICE_IMPORT_FILE_INVALID（rule=upload_not_found）；产品不存在与节点类型不支持；文件整体不合法时任务直接失败、
// 不生成明细文件（签发下载地址返回 rule=absent），活动任务数恢复。
func TestImportTaskUploadRules(t *testing.T) {
	e := newTaskEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	edge := e.putProduct(tenant, "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_EDGE)
	other := idgen.New()
	foreign := e.putProduct(other, "c3D4e5F6g7H", productv1.NodeType_NODE_TYPE_DIRECT)
	aliceID := idgen.NewString()
	alice := e.user(t, tenant, aliceID, principal.ScopeAll)
	stranger := e.user(t, other, aliceID, principal.ScopeAll)
	bob := e.user(t, tenant, "", principal.ScopeAll)

	_, err := e.imports.GenerateDeviceImportUploadUrl(alice, &devicev1.GenerateDeviceImportUploadUrlRequest{
		ContentLengthBytes: e.cfg.Import.MaxBytes + 1,
	})
	_, reason, md := errInfo(err)
	assert.Equal(t, biz.ErrDeviceImportFileInvalid.Reason(), reason)
	assert.Equal(t, biz.FileRuleTooLarge, md["rule"])

	uploadID := e.upload(t, alice, importFile(validRows("a", 1)...))
	create := func(ctx context.Context, product uuid.UUID, upload string) error {
		_, err := e.imports.CreateDeviceImportTask(ctx, &devicev1.CreateDeviceImportTaskRequest{
			DeviceImportTask: &devicev1.DeviceImportTask{Product: "products/" + product.String(), UploadId: upload},
		})
		return err
	}
	for name, err := range map[string]error{
		"others_upload":  create(bob, product, uploadID),
		"foreign_upload": create(stranger, foreign, uploadID),
		"missing_upload": create(alice, product, idgen.New().String()),
	} {
		_, reason, md := errInfo(err)
		assert.Equal(t, biz.ErrDeviceImportFileInvalid.Reason(), reason, name)
		assert.Equal(t, biz.FileRuleUploadNotFound, md["rule"], name)
	}
	code, reason, _ := errInfo(create(alice, foreign, uploadID))
	assert.Equal(t, errorx.CodeNotFound, code)
	assert.Equal(t, biz.ErrDeviceProductNotFound.Reason(), reason)
	assert.Equal(t, biz.ErrDeviceProductNotFound.Reason(), reasonOfErr(create(alice, idgen.New(), uploadID)))
	assert.Equal(t, biz.ErrDeviceNodeTypeUnsupported.Reason(), reasonOfErr(create(alice, edge, uploadID)))
	for _, tid := range []uuid.UUID{tenant, other} {
		assert.Equal(t, 0, e.count(t, `SELECT count(*) FROM device_task WHERE tenant_id = $1`, tid), "被拒时不建任务")
	}

	task := e.startImport(t, alice, product, []byte("name,deviceName\r\nx,dev-0001\r\n"))
	done := e.waitImport(t, alice, task.GetName())
	require.Equal(t, devicev1.DeviceImportTask_STATE_FAILED, done.GetState())
	assert.Nil(t, done.GetResult().GetFailureFile())
	_, err = e.imports.GenerateDeviceImportTaskDownloadUrl(alice, &devicev1.GenerateDeviceImportTaskDownloadUrlRequest{
		Name: task.GetName(), File: devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_FAILURES,
	})
	_, reason, md = errInfo(err)
	assert.Equal(t, biz.ErrDeviceTaskFileUnavailable.Reason(), reason)
	assert.Equal(t, map[string]string{"file": "failures", "rule": biz.FileRuleAbsent}, md)
	assert.Equal(t, 0, e.count(t, `SELECT active_task_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
}

// TestTaskVisibilityAndPermissions 覆盖 G9 的任务部分：低范围用户读取、列出、取消、下载他人的导入导出任务返回
// *_TASK_NOT_FOUND（列表不含），全部范围的用户可见；只有任务权限码、没有设备权限码的主体创建导入导出任务、签发上传地址与
// 导出下载地址被拒；他租户的任务不可见。
func TestTaskVisibilityAndPermissions(t *testing.T) {
	e := newTaskEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	dept := idgen.New()
	owner := e.user(t, tenant, "", principal.ScopeAll)
	low := e.user(t, tenant, "", principal.ScopeOrg, dept)
	admin := e.user(t, tenant, "", principal.ScopeAll)
	stranger := e.user(t, idgen.New(), "", principal.ScopeAll)

	imp := e.waitImport(t, owner, e.startImport(t, owner, product, importFile(validRows("v", 2)...)).GetName())
	exp, err := e.exports.CreateDeviceExportTask(owner, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{},
	})
	require.NoError(t, err)
	exp = e.waitExport(t, owner, exp.GetName())
	require.Equal(t, devicev1.DeviceExportTask_STATE_SUCCEEDED, exp.GetState(), exp.GetError().String())

	for who, ctx := range map[string]context.Context{"low_scope": low, "other_tenant": stranger} {
		calls := map[string]error{}
		_, calls["get_import"] = e.imports.GetDeviceImportTask(ctx, &devicev1.GetDeviceImportTaskRequest{Name: imp.GetName()})
		_, calls["cancel_import"] = e.imports.CancelDeviceImportTask(ctx,
			&devicev1.CancelDeviceImportTaskRequest{Name: imp.GetName()})
		_, calls["download_import"] = e.imports.GenerateDeviceImportTaskDownloadUrl(ctx,
			&devicev1.GenerateDeviceImportTaskDownloadUrlRequest{
				Name: imp.GetName(), File: devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_RESULT,
			})
		_, calls["get_export"] = e.exports.GetDeviceExportTask(ctx, &devicev1.GetDeviceExportTaskRequest{Name: exp.GetName()})
		_, calls["cancel_export"] = e.exports.CancelDeviceExportTask(ctx,
			&devicev1.CancelDeviceExportTaskRequest{Name: exp.GetName()})
		_, calls["download_export"] = e.exports.GenerateDeviceExportTaskDownloadUrl(ctx,
			&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: exp.GetName()})
		for name, err := range calls {
			want := biz.ErrDeviceImportTaskNotFound.Reason()
			if strings.HasSuffix(name, "export") {
				want = biz.ErrDeviceExportTaskNotFound.Reason()
			}
			assert.Equal(t, want, reasonOfErr(err), who+"/"+name)
		}
		il, err := e.imports.ListDeviceImportTasks(ctx, &devicev1.ListDeviceImportTasksRequest{})
		require.NoError(t, err)
		assert.Empty(t, il.GetDeviceImportTasks(), who)
		el, err := e.exports.ListDeviceExportTasks(ctx, &devicev1.ListDeviceExportTasksRequest{})
		require.NoError(t, err)
		assert.Zero(t, el.GetTotalSize(), who)
	}

	// 全部范围的用户可见他人的任务；列表过滤 state、creator 与 create_time
	il, err := e.imports.ListDeviceImportTasks(admin, &devicev1.ListDeviceImportTasksRequest{
		Filter: fmt.Sprintf(`state = STATE_SUCCEEDED AND creator = %q AND create_time < %q`, imp.GetCreator(),
			time.Now().Add(time.Hour).UTC().Format(time.RFC3339)),
	})
	require.NoError(t, err)
	require.Len(t, il.GetDeviceImportTasks(), 1)
	assert.Equal(t, imp.GetName(), il.GetDeviceImportTasks()[0].GetName())
	_, err = e.imports.ListDeviceImportTasks(admin, &devicev1.ListDeviceImportTasksRequest{Filter: `state = BOGUS`})
	code, _, _ := errInfo(err)
	assert.Equal(t, errorx.CodeInvalidArgument, code)
	_, err = e.exports.GenerateDeviceExportTaskDownloadUrl(admin,
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: exp.GetName()})
	require.NoError(t, err)

	// 只有任务权限码、没有设备权限码（应用的 scope 限定为两个任务资源）
	taskOnly := e.as(t, &principal.Principal{
		Type: principal.TypeApp, ID: idgen.New().String(), TenantID: tenant.String(), Roles: []string{"device_admin"},
		Scopes: []string{"device:deviceImportTask:*", "device:deviceExportTask:*"}, DataScope: principal.ScopeAll,
	})
	denied := map[string]error{}
	_, denied["upload"] = e.imports.GenerateDeviceImportUploadUrl(taskOnly,
		&devicev1.GenerateDeviceImportUploadUrlRequest{ContentLengthBytes: 10})
	_, denied["create_import"] = e.imports.CreateDeviceImportTask(taskOnly, &devicev1.CreateDeviceImportTaskRequest{
		DeviceImportTask: &devicev1.DeviceImportTask{Product: "products/" + product.String(), UploadId: idgen.New().String()},
	})
	_, denied["create_export"] = e.exports.CreateDeviceExportTask(taskOnly, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{},
	})
	_, denied["download_export"] = e.exports.GenerateDeviceExportTaskDownloadUrl(taskOnly,
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: exp.GetName()})
	for name, err := range denied {
		code, _, _ := errInfo(err)
		assert.Equal(t, errorx.CodePermissionDenied, code, name)
	}
	_, err = e.imports.GetDeviceImportTask(taskOnly, &devicev1.GetDeviceImportTaskRequest{Name: imp.GetName()})
	require.NoError(t, err, "读取任务只需要任务权限码")
}

// TestImportTaskQuotaExceeded 覆盖配额不足：剩余配额只够部分行时整批失败（不出现半批），其余行计为 NOT_PROCESSED，任务经收尾以
// QUOTA_EXCEEDED 失败；终态后能下载 result.csv 与 failures.csv，计数与行一致。
func TestImportTaskQuotaExceeded(t *testing.T) {
	e := newTaskEnv(t, func(c *conf.Config) { c.Quota.DevicesPerTenant = 600 })
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	task := e.startImport(t, ctx, product, importFile(validRows("q", 1200)...))
	done := e.waitImport(t, ctx, task.GetName())
	require.Equal(t, devicev1.DeviceImportTask_STATE_FAILED, done.GetState())
	_, reason, md := taskErr(done.GetError())
	assert.Equal(t, errorx.ReasonQuotaExceeded, reason)
	assert.Equal(t, biz.QuotaDevicesPerTenant, md["quota"])
	res := done.GetResult()
	assert.Equal(t, int32(1200), res.GetTotalRows())
	assert.Equal(t, int32(500), res.GetCreatedCount())
	assert.Equal(t, int32(700), res.GetFailedCount())
	failures := e.importDownload(t, ctx, task.GetName(), devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_FAILURES)
	assert.Equal(t, map[string]int{"QUOTA_EXCEEDED": 500, "NOT_PROCESSED": 200}, reasons(failures))
	result := e.importDownload(t, ctx, task.GetName(), devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_RESULT)
	assert.Len(t, result, 501)
	assert.Equal(t, 500, e.count(t, `SELECT count(*) FROM device WHERE tenant_id = $1`, tenant), "配额不足的批次整批不建")
	assert.Equal(t, 500, e.count(t, `SELECT device_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
}

// taskErr 返回任务 error（google.rpc.Status）的类别、reason 与 metadata。
func taskErr(st *statuspb.Status) (errorx.Code, string, map[string]string) {
	return errInfo(status.ErrorProto(st))
}

// exportDownload 签发导出文件的下载地址并下载。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *taskEnv) exportDownload(t *testing.T, ctx context.Context, name string) []byte {
	t.Helper()
	g, err := e.exports.GenerateDeviceExportTaskDownloadUrl(ctx,
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: name})
	require.NoError(t, err)
	return getObject(ctx, t, g.GetDownloadUrl())
}

// importColumnsOf 从导出 CSV 中取出导入允许的列，组成可再导入的文件（「导出 → 再导入」往返）。
func importColumnsOf(t *testing.T, records [][]string) []byte {
	t.Helper()
	keep := []string{"deviceName", "displayName", "tags", "longitude", "latitude", "altitude", "coordinateSystem"}
	idx := make([]int, len(keep))
	for i, name := range keep {
		idx[i] = slices.Index(records[0], name)
		require.GreaterOrEqual(t, idx[i], 0, name)
	}
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	for _, r := range records {
		row := make([]string, len(idx))
		for i, j := range idx {
			row[i] = r[j]
		}
		require.NoError(t, w.Write(row))
	}
	w.Flush()
	return buf.Bytes()
}

// TestExportTaskFlow 覆盖导出：结果只含创建者数据范围快照内的设备；不含密钥；自由文本以 = + - @ 开头时转义，「导出 → 再导入」
// 往返后昵称、标签与位置不变；下载地址写审计；条件引用不存在的分组在创建时被拒。
func TestExportTaskFlow(t *testing.T) {
	e := newTaskEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	copyProduct := e.putProduct(tenant, "c3D4e5F6g7H", productv1.NodeType_NODE_TYPE_DIRECT)
	inside, outside := idgen.New(), idgen.New()
	admin := e.user(t, tenant, "", principal.ScopeAll)
	secrets := make([]string, 0, 4)
	for i, spec := range []struct {
		name, display string
		dept          uuid.UUID
		tags          map[string]string
	}{
		{"@dev-001", "=HYPERLINK(\"x\")", inside, map[string]string{"note": "=x;y", "a": "1"}},
		{"-dev-002", "+1", inside, nil},
		{"dev-003", "plain", inside, map[string]string{"b": "c=d\\e"}},
		{"dev-004", "outside", outside, nil},
	} {
		resp := e.create(t, admin, product, spec.name, func(d *devicev1.Device) {
			d.DisplayName, d.Department, d.Tags = spec.display, "departments/"+spec.dept.String(), spec.tags
			if i == 0 {
				d.Location = &commonv1.GeoLocation{Longitude: 121.4737, Latitude: 31.2304, Altitude: 12.5}
			}
		})
		secrets = append(secrets, resp.GetDeviceSecret())
	}
	low := e.user(t, tenant, "", principal.ScopeOrg, inside)

	_, err := e.exports.CreateDeviceExportTask(low, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{Filter: `group="deviceGroups/` + idgen.New().String() + `"`},
	})
	_, reason, md := errInfo(err)
	assert.Equal(t, errorx.ReasonInvalidArgument, reason)
	assert.Equal(t, "group_not_found at 0", md["field.filter"])

	task, err := e.exports.CreateDeviceExportTask(low, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{Filter: `device_name = "dev-*" OR device_name="@dev-001" OR ` +
			`device_name="-dev-002"`},
	})
	require.NoError(t, err)
	assert.Equal(t, `device_name = "dev-*" OR device_name = "@dev-001" OR device_name = "-dev-002"`, task.GetFilter(),
		"保存规范形式")
	done := e.waitExport(t, low, task.GetName())
	require.Equal(t, devicev1.DeviceExportTask_STATE_SUCCEEDED, done.GetState(), done.GetError().String())
	assert.Equal(t, int32(3), done.GetResult().GetRowCount(), "只含创建者范围内的设备")
	assert.Equal(t, int32(100), done.GetProgressPercent())

	body := e.exportDownload(t, low, task.GetName())
	assert.Equal(t, done.GetResult().GetFile().GetSizeBytes(), int64(len(body)))
	for _, s := range secrets {
		assert.NotContains(t, string(body), s, "导出不含密钥")
	}
	records := readCSV(t, body)
	assert.Equal(t, biz.ExportHeader, records[0])
	require.Len(t, records, 4)
	byName := map[string][]string{}
	for _, r := range records[1:] {
		byName[r[2]] = r
	}
	require.Contains(t, byName, "'@dev-001")
	require.Contains(t, byName, "'-dev-002")
	first := byName["'@dev-001"]
	assert.Equal(t, `'=HYPERLINK("x")`, first[3])
	assert.Equal(t, `a=1;note=\=x\;y`, first[6])
	assert.Equal(t, []string{"121.4737", "31.2304", "12.5", "WGS84"}, first[7:11])
	assert.Equal(t, "'+1", byName["'-dev-002"][3])
	assert.Equal(t, "STATE_INACTIVE", first[4])
	assert.Equal(t, "departments/"+inside.String(), first[5])
	assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM mq_outbox WHERE tenant_id = $1
AND subject = 'audit.device.device_export_task.download_url_generated'`, tenant))

	// 往返：导出的导入列再导入到另一个产品，昵称、标签与位置不变
	imp := e.waitImport(t, admin, e.startImport(t, admin, copyProduct, importColumnsOf(t, records)).GetName())
	require.Equal(t, int32(3), imp.GetResult().GetCreatedCount(), imp.GetResult().String())
	list, err := e.devices.ListDevices(admin, &devicev1.ListDevicesRequest{
		Filter: `product_key="c3D4e5F6g7H"`, OrderBy: "create_time",
	})
	require.NoError(t, err)
	got := map[string]*devicev1.Device{}
	for _, d := range list.GetDevices() {
		got[d.GetDeviceName()] = d
	}
	assert.Equal(t, `=HYPERLINK("x")`, got["@dev-001"].GetDisplayName())
	assert.Equal(t, map[string]string{"note": "=x;y", "a": "1"}, got["@dev-001"].GetTags())
	assert.InDelta(t, 12.5, got["@dev-001"].GetLocation().GetAltitude(), 1e-9)
	assert.Equal(t, "+1", got["-dev-002"].GetDisplayName())
	assert.Equal(t, map[string]string{"b": "c=d\\e"}, got["dev-003"].GetTags())

	// 零行导出：匹配 0 台设备时仍成功并生成仅含表头的 CSV
	emptyTask, err := e.exports.CreateDeviceExportTask(admin, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{Filter: `device_name = "no-such-device-*"`},
	})
	require.NoError(t, err)
	emptyDone := e.waitExport(t, admin, emptyTask.GetName())
	require.Equal(t, devicev1.DeviceExportTask_STATE_SUCCEEDED, emptyDone.GetState(), emptyDone.GetError().String())
	assert.Zero(t, emptyDone.GetResult().GetRowCount())
	emptyBody := e.exportDownload(t, admin, emptyTask.GetName())
	assert.Equal(t, emptyDone.GetResult().GetFile().GetSizeBytes(), int64(len(emptyBody)))
	assert.Equal(t, [][]string{biz.ExportHeader}, readCSV(t, emptyBody))
}

// TestExportTaskLimitExceeded 覆盖导出上限：首步计数超过 export.max_rows 时任务以 DEVICE_EXPORT_LIMIT_EXCEEDED（metadata
// limit）失败，没有结果文件。
func TestExportTaskLimitExceeded(t *testing.T) {
	e := newTaskEnv(t, func(c *conf.Config) { c.Export.MaxRows = 2 })
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	for i := range 3 {
		e.create(t, ctx, product, fmt.Sprintf("dev-%04d", i))
	}
	task, err := e.exports.CreateDeviceExportTask(ctx, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{},
	})
	require.NoError(t, err)
	done := e.waitExport(t, ctx, task.GetName())
	require.Equal(t, devicev1.DeviceExportTask_STATE_FAILED, done.GetState())
	_, reason, md := taskErr(done.GetError())
	assert.Equal(t, biz.ErrDeviceExportLimitExceeded.Reason(), reason)
	assert.Equal(t, "2", md["limit"])
	_, err = e.exports.GenerateDeviceExportTaskDownloadUrl(ctx,
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: task.GetName()})
	_, reason, md = errInfo(err)
	assert.Equal(t, biz.ErrDeviceTaskFileUnavailable.Reason(), reason)
	assert.Equal(t, biz.FileRuleAbsent, md["rule"])
	assert.Equal(t, 0, e.count(t, `SELECT active_task_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
	assert.Equal(t, 1, e.count(t, `SELECT export_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
}

// TestExportUnderSlowQueries 覆盖第 13 节的慢查询隔离（T5 部分）：两个租户持续发出慢查询、占满按租户的名额与查询池时，第三个
// 租户的导出照常成功（导出的计数与分页读取走业务池中导出 durable 的连接预算，不占查询池与按租户的名额）。
func TestExportUnderSlowQueries(t *testing.T) {
	e := newTaskEnv(t, func(c *conf.Config) { c.QueryDB.MaxConns = 4 })
	noisy := []uuid.UUID{idgen.New(), idgen.New()}
	for _, tenant := range noisy {
		e.seedBulk(t, tenant, 150000)
	}
	quiet := idgen.New()
	product := e.putProduct(quiet, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	quietCtx := e.user(t, quiet, "", principal.ScopeAll)
	for i := range 5 {
		e.create(t, quietCtx, product, fmt.Sprintf("dev-%04d", i))
	}

	load := startBackground(t)
	var limited atomic.Int64
	for _, tenant := range noisy {
		ctx := e.user(t, tenant, "", principal.ScopeAll)
		for range slowWorkers {
			load.Go(func() {
				_, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{Filter: slowFilter})
				if _, reason, md := errInfo(err); reason == errorx.ReasonRateLimited {
					limited.Add(1)
					load.backoff(md)
				}
			})
		}
	}
	require.Eventually(t, func() bool { return limited.Load() > 0 }, time.Minute, 50*time.Millisecond, "慢查询已占满名额")
	for range 3 {
		task, err := e.exports.CreateDeviceExportTask(quietCtx, &devicev1.CreateDeviceExportTaskRequest{
			DeviceExportTask: &devicev1.DeviceExportTask{Filter: `device_name="dev-*"`},
		})
		require.NoError(t, err)
		done := e.waitExport(t, quietCtx, task.GetName())
		require.Equal(t, devicev1.DeviceExportTask_STATE_SUCCEEDED, done.GetState(), done.GetError().String())
		assert.Equal(t, int32(5), done.GetResult().GetRowCount())
	}
	load.Stop()
}
