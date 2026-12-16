//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// TestDeviceOverGateway 验证真实租户与本地全栈，设备、分组、任务与删除保护全部经网关。
func TestDeviceOverGateway(t *testing.T) {
	g := newGateway(t)
	e := requireEnv(t, "DEVICE_GRPC_ADDR", "KEYS_DIR", "S3_ENDPOINT")
	tenant, owner := g.tenantAdmin(t)
	_, outsider := g.tenantAdmin(t)
	p := owner.createProduct(t, &productv1.Product{
		DisplayName: "设备验收水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: productWaterPump,
	})
	d := owner.createDevice(t, p.GetName(), "pump-main")
	resource := d.GetDevice().GetName()
	require.Equal(t, devicev1.Device_STATE_INACTIVE, d.GetDevice().GetState())
	require.Len(t, d.GetDeviceSecret(), 32)

	t.Run("有设备的产品不能删除", func(t *testing.T) {
		r := owner.call(t, http.MethodDelete, "/api/v1/"+p.GetName(), nil)
		require.Equal(t, "PRODUCT_HAS_DEVICES", r.body.Reason)
	})
	t.Run("跨租户读写被拒", func(t *testing.T) {
		path := "/api/v1/" + resource
		for _, method := range []string{http.MethodGet, http.MethodDelete} {
			r := outsider.call(t, method, path, nil)
			require.Equal(t, http.StatusNotFound, r.status)
			assert.Equal(t, "DEVICE_NOT_FOUND", r.body.Reason)
		}
		var got devicev1.Device
		r := owner.call(t, http.MethodGet, path, nil)
		r.decode(t, &got)
		assert.Equal(t, d.GetDevice().GetEtag(), got.GetEtag())
		assert.False(t, strings.Contains(r.raw, "deviceSecret"))
	})
	t.Run("凭证轮换与启停", func(t *testing.T) {
		owner.checkDeviceCredentials(t, d, deviceInternal(t, e, "connector"))
	})
	t.Run("批量注册、标签与分组", func(t *testing.T) {
		owner.checkGroups(t, p, tenant.id, deviceInternal(t, e, "data"))
	})
	t.Run("导入千行、导出与任务数据范围", func(t *testing.T) {
		owner.checkTasks(t, tenant, p.GetName(), e["S3_ENDPOINT"])
	})
	t.Run("删除后同名重建", func(t *testing.T) {
		r := owner.call(t, http.MethodDelete, "/api/v1/"+resource, nil)
		require.Equal(t, 2, r.status/100, r.body.Reason)
		recreated := owner.createDevice(t, p.GetName(), d.GetDevice().GetDeviceName())
		assert.NotEqual(t, resource, recreated.GetDevice().GetName())
	})
}

// decodePrivate 避免断言失败时把密钥或带签名的下载地址写入测试日志。
func (r gwReply) decodePrivate(t *testing.T, out proto.Message) {
	t.Helper()
	require.Equal(t, 2, r.status/100, r.body.Reason)
	require.True(t, protojson.Unmarshal([]byte(r.raw), out) == nil, "解析敏感响应失败")
}

func (a tenantAPI) createDevice(t *testing.T, product, name string) *devicev1.CreateDeviceResponse {
	t.Helper()
	var out devicev1.CreateDeviceResponse
	a.call(t, http.MethodPost, "/api/v1/devices", &devicev1.Device{
		Product: product, DeviceName: name,
	}).decodePrivate(t, &out)
	require.NotEmpty(t, out.GetDevice().GetName())
	return &out
}

func deviceInternal(t *testing.T, e map[string]string, svc string) devicev1.InternalServiceClient {
	t.Helper()
	cfg := grpcx.DefaultClientConfig("passthrough:///" + e["DEVICE_GRPC_ADDR"])
	cfg.MaxAttempts = 1
	c, err := grpcx.Dial(cfg, backendTokens(t, e, svc+"dev1", svc))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })
	return devicev1.NewInternalServiceClient(c)
}

func (a tenantAPI) checkDeviceCredentials(t *testing.T, created *devicev1.CreateDeviceResponse,
	connector devicev1.InternalServiceClient,
) {
	t.Helper()
	d := created.GetDevice()
	path := "/api/v1/" + d.GetName()
	lookup := func() *devicev1.DeviceAuthContext {
		res, err := connector.ResolveDeviceAuthContext(probeCtx(t), &devicev1.ResolveDeviceAuthContextRequest{
			ProductKey: d.GetProductKey(), DeviceName: d.GetDeviceName(),
		})
		require.NoError(t, err)
		require.Equal(t, d.GetName(), "devices/"+res.GetDeviceId())
		return res
	}
	var revealed devicev1.RevealDeviceSecretResponse
	a.call(t, http.MethodPost, path+":revealSecret", &devicev1.RevealDeviceSecretRequest{}).decodePrivate(t, &revealed)
	before := lookup()
	require.True(t, created.GetDeviceSecret() == revealed.GetDeviceSecret() &&
		before.GetDeviceSecret() == revealed.GetDeviceSecret())
	var reset devicev1.ResetDeviceSecretResponse
	a.call(t, http.MethodPost, path+":resetSecret", &devicev1.ResetDeviceSecretRequest{}).decodePrivate(t, &reset)
	after := lookup()
	require.Greater(t, after.GetCredentialRevision(), before.GetCredentialRevision())
	assert.True(t, reset.GetDeviceSecret() != before.GetDeviceSecret() && after.GetDeviceSecret() == reset.GetDeviceSecret())
	var state devicev1.Device
	a.call(t, http.MethodPost, path+":disable", &devicev1.DisableDeviceRequest{}).decode(t, &state)
	assert.Equal(t, devicev1.Device_STATE_DISABLED, state.GetState())
	assert.True(t, lookup().GetDisabled())
	a.call(t, http.MethodPost, path+":enable", &devicev1.EnableDeviceRequest{}).decode(t, &state)
	assert.Equal(t, devicev1.Device_STATE_INACTIVE, state.GetState())
	assert.False(t, lookup().GetDisabled())
}

func (a tenantAPI) listDevices(t *testing.T, filter string) *devicev1.ListDevicesResponse {
	t.Helper()
	var out devicev1.ListDevicesResponse
	a.call(t, http.MethodGet, "/api/v1/devices?filter="+url.QueryEscape(filter), nil).decode(t, &out)
	return &out
}

func (a tenantAPI) checkGroups(t *testing.T, p *productv1.Product, tenant string,
	data devicev1.InternalServiceClient,
) {
	t.Helper()
	batch := &devicev1.BatchCreateDevicesRequest{}
	for _, name := range []string{"pump-east", "pump-west"} {
		batch.Requests = append(batch.Requests, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
			Product: p.GetName(), DeviceName: name,
		}})
	}
	var created devicev1.BatchCreateDevicesResponse
	a.call(t, http.MethodPost, "/api/v1/devices:batchCreate", batch).decodePrivate(t, &created)
	require.Len(t, created.GetDevices(), 2)
	d := created.GetDevices()[0].GetDevice()
	var updated devicev1.Device
	a.call(t, http.MethodPatch, "/api/v1/"+d.GetName()+"?updateMask=tags", &devicev1.Device{
		Etag: d.GetEtag(), Tags: map[string]string{"region": "east"},
	}).decode(t, &updated)
	filter := fmt.Sprintf("product_key=%q AND tags.region=\"east\"", p.GetProductKey())
	require.Equal(t, int32(1), a.listDevices(t, filter).GetTotalSize())
	for _, group := range []*devicev1.DeviceGroup{
		{DisplayName: "静态泵组", Type: devicev1.DeviceGroup_TYPE_STATIC},
		{DisplayName: "动态泵组", Type: devicev1.DeviceGroup_TYPE_DYNAMIC, Filter: filter},
	} {
		var createdGroup devicev1.DeviceGroup
		a.call(t, http.MethodPost, "/api/v1/deviceGroups", group).decode(t, &createdGroup)
		name := createdGroup.GetName()
		if group.GetType() == devicev1.DeviceGroup_TYPE_STATIC {
			var added devicev1.AddDeviceGroupDevicesResponse
			a.call(t, http.MethodPost, "/api/v1/"+name+":addDevices", &devicev1.AddDeviceGroupDevicesRequest{
				Devices: []string{d.GetName()},
			}).decode(t, &added)
			assert.Equal(t, int32(1), added.GetMemberCount())
		}
		members := a.listDevices(t, fmt.Sprintf("group=%q", name)).GetDevices()
		require.Len(t, members, 1)
		assert.Equal(t, d.GetName(), members[0].GetName())
		targets, err := data.ResolveDeviceTargets(probeCtx(t), &devicev1.ResolveDeviceTargetsRequest{
			TenantId: tenant, Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: name},
			Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL},
		})
		require.NoError(t, err)
		require.Len(t, targets.GetTargets(), 1)
		assert.Equal(t, d.GetName(), "devices/"+targets.GetTargets()[0].GetDeviceId())
	}
	_, err := data.ResolveDeviceAuthContext(probeCtx(t), &devicev1.ResolveDeviceAuthContextRequest{
		ProductKey: p.GetProductKey(), DeviceName: d.GetDeviceName(),
	})
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
}

// taskObject 只向本地全栈的 S3 端点发送预签名请求，不跟随重定向，也不把签名写到测试输出。
func taskObject(t *testing.T, endpoint, signedURL string, headers map[string]string, payload []byte) []byte {
	t.Helper()
	method := http.MethodGet
	if payload != nil {
		method = http.MethodPut
	}
	req, err := http.NewRequestWithContext(probeCtx(t), method, signedURL, bytes.NewReader(payload))
	require.True(t, err == nil, "预签名地址无效")
	require.Equal(t, endpoint, req.URL.Scheme+"://"+req.URL.Host)
	require.True(t, strings.HasPrefix(req.URL.Path, "/iot-exports/"))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	require.True(t, err == nil, "访问预签名地址失败")
	defer func() { assert.NoError(t, res.Body.Close()) }()
	require.Equal(t, http.StatusOK, res.StatusCode)
	out, err := io.ReadAll(io.LimitReader(res.Body, 2<<20))
	require.NoError(t, err)
	return out
}

type deviceTask interface {
	proto.Message
	GetEndTime() *timestamppb.Timestamp
	GetName() string
}

func (a tenantAPI) awaitTask(t *testing.T, task deviceTask) {
	t.Helper()
	path := "/api/v1/" + task.GetName()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	require.Eventually(t, func() bool {
		r, err := a.g.tryCall(ctx, http.MethodGet, path, nil, a.auth)
		return err == nil && r.status == http.StatusOK && protojson.Unmarshal([]byte(r.raw), task) == nil &&
			task.GetEndTime() != nil
	}, 90*time.Second, 250*time.Millisecond, "任务 %s 未完成", path)
}

func deviceCSV(t *testing.T, body []byte) [][]string {
	t.Helper()
	assert.False(t, bytes.Contains(body, []byte("deviceSecret")), "结果不得包含密钥")
	records, err := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(body, []byte("\xef\xbb\xbf")))).ReadAll()
	require.NoError(t, err)
	require.NotEmpty(t, records)
	return records
}

func (a tenantAPI) checkTasks(t *testing.T, tenant e2eTenant, product, endpoint string) {
	t.Helper()
	var content bytes.Buffer
	content.WriteString("deviceName,displayName,tags\n")
	for n := range 997 {
		fmt.Fprintf(&content, "csv-%04d,=pump,region=sh\n", n)
	}
	content.WriteString("csv-0000,,\npump-main,,\n=bad,,\n")
	var upload devicev1.GenerateDeviceImportUploadUrlResponse
	a.call(t, http.MethodPost, "/api/v1/deviceImportTasks:generateUploadUrl",
		&devicev1.GenerateDeviceImportUploadUrlRequest{ContentLengthBytes: int64(content.Len())}).decodePrivate(t, &upload)
	taskObject(t, endpoint, upload.GetUploadUrl(), upload.GetHeaders(), content.Bytes())
	var task devicev1.DeviceImportTask
	a.call(t, http.MethodPost, "/api/v1/deviceImportTasks", &devicev1.DeviceImportTask{
		Product: product, UploadId: upload.GetUploadId(),
	}).decode(t, &task)
	a.awaitTask(t, &task)
	require.Equal(t, devicev1.DeviceImportTask_STATE_SUCCEEDED, task.GetState(), task.GetError().String())
	res := task.GetResult()
	require.Equal(t, int32(1000), res.GetTotalRows())
	require.Equal(t, int32(997), res.GetCreatedCount())
	require.Equal(t, int32(3), res.GetFailedCount())
	download := func(file devicev1.GenerateDeviceImportTaskDownloadUrlRequest_File) [][]string {
		var link devicev1.GenerateDeviceImportTaskDownloadUrlResponse
		a.call(t, http.MethodPost, "/api/v1/"+task.GetName()+":generateDownloadUrl",
			&devicev1.GenerateDeviceImportTaskDownloadUrlRequest{File: file}).decodePrivate(t, &link)
		return deviceCSV(t, taskObject(t, endpoint, link.GetDownloadUrl(), nil, nil))
	}
	bad := download(devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_FAILURES)
	require.Len(t, bad, 4)
	require.Equal(t, []string{"rowNumber", "deviceName", "reason", "detail"}, bad[0])
	assert.Equal(t, []string{"998", "csv-0000", "DEVICE_NAME_DUPLICATED"}, bad[1][:3])
	assert.Equal(t, []string{"999", "pump-main", "DEVICE_NAME_DUPLICATED"}, bad[2][:3])
	assert.Equal(t, []string{"1000", "'=bad", "INVALID_ARGUMENT"}, bad[3][:3])
	ok := download(devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_RESULT)
	require.Len(t, ok, 998)
	require.Equal(t, []string{"rowNumber", "deviceName", "device"}, ok[0])
	export := a.checkExport(t, endpoint, ok[1:])
	a.checkTaskScope(t, tenant, task.GetName(), export, ok[1][2])
}

func (a tenantAPI) checkExport(t *testing.T, endpoint string, imported [][]string) string {
	t.Helper()
	filter := "device_name=\"csv-*\" AND tags.region=\"sh\""
	require.Equal(t, int32(len(imported)), a.listDevices(t, filter).GetTotalSize())
	var task devicev1.DeviceExportTask
	a.call(t, http.MethodPost, "/api/v1/deviceExportTasks", &devicev1.DeviceExportTask{Filter: filter}).decode(t, &task)
	a.awaitTask(t, &task)
	require.Equal(t, devicev1.DeviceExportTask_STATE_SUCCEEDED, task.GetState(), task.GetError().String())
	require.Equal(t, int32(len(imported)), task.GetResult().GetRowCount())
	var link devicev1.GenerateDeviceExportTaskDownloadUrlResponse
	a.call(t, http.MethodPost, "/api/v1/"+task.GetName()+":generateDownloadUrl",
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{}).decodePrivate(t, &link)
	out := deviceCSV(t, taskObject(t, endpoint, link.GetDownloadUrl(), nil, nil))
	require.Len(t, out, len(imported)+1)
	require.Equal(t, []string{
		"device", "productKey", "deviceName", "displayName", "state", "department", "tags",
		"longitude", "latitude", "altitude", "coordinateSystem", "activateTime", "createTime",
	}, out[0])
	want := make(map[string]string, len(imported))
	for _, row := range imported {
		want[row[2]] = row[1]
	}
	for _, row := range out[1:] {
		require.Equal(t, want[row[0]], row[2])
		require.Equal(t, "'=pump", row[3], "导出文件转义公式前缀")
		delete(want, row[0])
	}
	assert.Empty(t, want)
	return task.GetName()
}

// checkTaskScope 构造与管理员同租户、有读取权限但仅可见本人数据的用户。
func (a tenantAPI) checkTaskScope(t *testing.T, tenant e2eTenant, imp, exp, device string) {
	t.Helper()
	var role iamv1.Role
	a.call(t, http.MethodPost, "/api/v1/roles", &iamv1.Role{
		Code: "self_reader", DisplayName: "本人设备", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{"device:device:read", "device:deviceImportTask:read", "device:deviceExportTask:read"},
	}).decode(t, &role)
	var u iamv1.User
	a.call(t, http.MethodPost, "/api/v1/users", &iamv1.User{
		Username: "operator", DisplayName: "设备操作员", Password: iamInitialPassword, Roles: []string{role.GetName()},
	}).decode(t, &u)
	self := tenantAPI{g: a.g, auth: a.g.firstLogin(t, tenant.code, u.GetUsername()).auth()}
	assert.Zero(t, self.listDevices(t, "device_name=\"csv-*\"").GetTotalSize())
	for name, reason := range map[string]string{
		device: "DEVICE_NOT_FOUND", imp: "DEVICE_IMPORT_TASK_NOT_FOUND", exp: "DEVICE_EXPORT_TASK_NOT_FOUND",
	} {
		r := self.call(t, http.MethodGet, "/api/v1/"+name, nil)
		require.Equal(t, http.StatusNotFound, r.status, name)
		assert.Equal(t, reason, r.body.Reason)
	}
	r := self.call(t, http.MethodPost, "/api/v1/"+exp+":generateDownloadUrl",
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{})
	require.Equal(t, "DEVICE_EXPORT_TASK_NOT_FOUND", r.body.Reason)
}
