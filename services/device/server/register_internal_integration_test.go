//go:build integration

package server

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// 本文件是 InternalService 的模块内装配集成测试（T2 的 CountProductDevices；T6 追加认证上下文、设备集合与设备身份）。

// serviceCtx 返回以签发方 s 的服务身份调用的 context。
func serviceCtx(t *testing.T, s *testutil.Signer) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, serviceToken(t, s))
}

// TestCountProductDevices 覆盖 P-N-1 的 device 部分：主体为 SERVICE(product) 时返回产品下未删除的设备数（产品不存在为 0、
// 不计他租户与已删除的设备）；未登记的服务、白名单外的服务与用户主体被拒，调用按调用方计数。
func TestCountProductDevices(t *testing.T) {
	e := newDevEnv(t)
	internal := devicev1.NewInternalServiceClient(e.conn)
	tenant, other := idgen.New(), idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	devices := []string{
		e.create(t, ctx, product, "dev-0001").GetDevice().GetName(),
		e.create(t, ctx, product, "dev-0002").GetDevice().GetName(),
		e.create(t, ctx, product, "dev-0003").GetDevice().GetName(),
	}
	_, err := e.devices.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: devices[0]})
	require.NoError(t, err)
	otherProduct := e.putProduct(other, "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_DIRECT)
	e.create(t, e.user(t, other, "", principal.ScopeAll), otherProduct, "dev-0001")

	count := func(tenant, product uuid.UUID) (int64, error) {
		resp, err := internal.CountProductDevices(serviceCtx(t, e.productSv), &devicev1.CountProductDevicesRequest{
			TenantId: tenant.String(), ProductId: product.String(),
		})
		return resp.GetDeviceCount(), err
	}
	n, err := count(tenant, product)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n, "只计未删除的设备")
	n, err = count(tenant, idgen.New())
	require.NoError(t, err)
	assert.Zero(t, n, "产品不存在为 0，不报错")
	n, err = count(other, product)
	require.NoError(t, err)
	assert.Zero(t, n, "租户来自请求参数，只在该租户内读取")
	_, err = e.admin.Exec(t.Context(), `UPDATE device_product_state SET tombstone_time = now(),
product_delete_time = now() WHERE product_id = $1`, product)
	require.NoError(t, err)
	n, err = count(tenant, product)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n, "墓碑产品下保留的设备照常计数")

	req := &devicev1.CountProductDevicesRequest{TenantId: tenant.String(), ProductId: product.String()}
	for name, c := range map[string]context.Context{
		"unregistered_service": serviceCtx(t, e.rogue),
		"service_not_allowed":  serviceCtx(t, e.data),
		"user":                 ctx,
	} {
		_, err := internal.CountProductDevices(c, req)
		assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err), name)
	}
	_, body := e.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_device_internal_calls_total{caller="product",`+
		`method="/iot.device.v1.InternalService/CountProductDevices",result="allowed"} 4`)
	assert.Contains(t, body, `iot_device_internal_calls_total{caller="unknown",`+
		`method="/iot.device.v1.InternalService/CountProductDevices",result="denied"} 1`)
	assert.Contains(t, body, `iot_device_internal_calls_total{caller="data",`+
		`method="/iot.device.v1.InternalService/CountProductDevices",result="denied"} 1`)
}

// internalEnv 是 T6 三个内部方法的测试环境：设备与分组服务（准备数据）和内部接口客户端。
type internalEnv struct {
	*groupEnv
	internal devicev1.InternalServiceClient
	// dataTargetCalls 为经 resolveTargets 以 data 身份调用 ResolveDeviceTargets 的次数（核对调用方计数）。
	dataTargetCalls int
}

// resolveTargets 以 data 的服务身份解析一页设备集合，并累计调用次数。
func (e *internalEnv) resolveTargets(t *testing.T, req *devicev1.ResolveDeviceTargetsRequest,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	t.Helper()
	e.dataTargetCalls++
	return e.internal.ResolveDeviceTargets(serviceCtx(t, e.data), req)
}

// metricValue 返回 /metrics 文本中序列 series（指标名与标签）的值；序列不存在时测试失败。
func metricValue(t *testing.T, body, series string) float64 {
	t.Helper()
	for line := range strings.Lines(body) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), series+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			require.NoError(t, err, series)
			return f
		}
	}
	require.Failf(t, "缺少指标序列", "%s", series)
	return 0
}

func newInternalEnv(t *testing.T, mutate ...func(c *conf.Config)) *internalEnv {
	t.Helper()
	e := newGroupEnv(t, mutate...)
	return &internalEnv{groupEnv: e, internal: devicev1.NewInternalServiceClient(e.conn)}
}

// authContext 以 connector 的服务身份读取认证上下文。
func (e *internalEnv) authContext(t *testing.T, pk, dn string) (*devicev1.DeviceAuthContext, error) {
	t.Helper()
	return e.internal.ResolveDeviceAuthContext(serviceCtx(t, e.connector),
		&devicev1.ResolveDeviceAuthContextRequest{ProductKey: pk, DeviceName: dn})
}

// identity 以 pki 的服务身份核对设备身份。
func (e *internalEnv) identity(t *testing.T, tenant uuid.UUID, pk, dn string, scope *devicev1.TargetScope,
) (*devicev1.ResolveDeviceIdentityResponse, error) {
	t.Helper()
	return e.internal.ResolveDeviceIdentity(serviceCtx(t, e.pki), &devicev1.ResolveDeviceIdentityRequest{
		TenantId: tenant.String(), ProductKey: pk, DeviceName: dn, Scope: scope,
	})
}

// allScope 返回数据范围为全部的快照。
func allScope() *devicev1.TargetScope {
	return &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL}
}

// deviceID 返回设备资源名中的 ID。
func deviceID(d *devicev1.Device) string { return d.GetName()[len("devices/"):] }

// TestResolveDeviceAuthContext 覆盖第 6.7 节与 G2 的认证上下文部分：返回明文密钥、租户 / 产品 / 设备 ID 与两个版本号；
// 重置密钥后返回新密钥与更大的 credential_revision；禁用的设备照常返回 disabled=true；不存在、已删除、产品不存在与墓碑
// 产品都返回相同的 DEVICE_NOT_FOUND（设备身份同样）；只有 connector 能调用，按调用方与结果计数。
func TestResolveDeviceAuthContext(t *testing.T) {
	e := newInternalEnv(t)
	tenant := idgen.New()
	const pk = "a1B2c3D4e5F"
	product := e.putProduct(tenant, pk, productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	created := e.create(t, ctx, product, "dev-0001")
	dev := created.GetDevice()

	ac, err := e.authContext(t, pk, "dev-0001")
	require.NoError(t, err)
	assert.Equal(t, created.GetDeviceSecret(), ac.GetDeviceSecret())
	assert.Equal(t, tenant.String(), ac.GetTenantId())
	assert.Equal(t, product.String(), ac.GetProductId())
	assert.Equal(t, deviceID(dev), ac.GetDeviceId())
	assert.False(t, ac.GetDisabled())
	assert.Equal(t, int64(1), ac.GetCredentialRevision())
	firstRevision := ac.GetRevision()

	reset, err := e.devices.ResetDeviceSecret(ctx, &devicev1.ResetDeviceSecretRequest{Name: dev.GetName()})
	require.NoError(t, err)
	ac, err = e.authContext(t, pk, "dev-0001")
	require.NoError(t, err)
	assert.Equal(t, reset.GetDeviceSecret(), ac.GetDeviceSecret(), "重置后返回新密钥")
	assert.NotEqual(t, created.GetDeviceSecret(), ac.GetDeviceSecret())
	assert.Equal(t, int64(2), ac.GetCredentialRevision(), "凭证版本递增")
	assert.Greater(t, ac.GetRevision(), firstRevision)

	_, err = e.devices.DisableDevice(ctx, &devicev1.DisableDeviceRequest{Name: dev.GetName()})
	require.NoError(t, err)
	ac, err = e.authContext(t, pk, "dev-0001")
	require.NoError(t, err)
	assert.True(t, ac.GetDisabled(), "禁用的设备照常返回")
	id, err := e.identity(t, tenant, pk, "dev-0001", allScope())
	require.NoError(t, err)
	assert.True(t, id.GetDisabled())

	// 不存在的几种情形：设备名不存在、产品不存在、已删除、墓碑产品——认证上下文与设备身份返回相同的原因与 metadata 键
	gone := e.create(t, ctx, product, "dev-0002").GetDevice()
	_, err = e.devices.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: gone.GetName()})
	require.NoError(t, err)
	tombProduct := e.putProduct(tenant, "c3D4e5F6g7H", productv1.NodeType_NODE_TYPE_DIRECT)
	e.create(t, ctx, tombProduct, "dev-0003")
	_, err = e.admin.Exec(t.Context(), `UPDATE device_product_state SET tombstone_time = now(),
product_delete_time = now() WHERE product_id = $1`, tombProduct)
	require.NoError(t, err)
	for name, key := range map[string][2]string{
		"absent":     {pk, "dev-9999"},
		"no_product": {"zZ9yY8xX7", "dev-0001"},
		"deleted":    {pk, "dev-0002"},
		"tombstone":  {"c3D4e5F6g7H", "dev-0003"},
	} {
		_, err := e.authContext(t, key[0], key[1])
		code, reason, md := errInfo(err)
		assert.Equal(t, errorx.CodeNotFound, code, name)
		assert.Equal(t, "DEVICE_NOT_FOUND", reason, name)
		assert.Equal(t, map[string]string{"product_key": key[0], "device_name": key[1]}, md, name)
		_, err = e.identity(t, tenant, key[0], key[1], allScope())
		_, idReason, idMD := errInfo(err)
		assert.Equal(t, reason, idReason, "设备身份与认证上下文的原因相同：%s", name)
		assert.Equal(t, md, idMD, name)
	}

	// 只有 connector 能读取认证上下文
	req := &devicev1.ResolveDeviceAuthContextRequest{ProductKey: pk, DeviceName: "dev-0001"}
	for name, c := range map[string]context.Context{
		"pki": serviceCtx(t, e.pki), "unregistered": serviceCtx(t, e.rogue), "user": ctx,
	} {
		_, err := e.internal.ResolveDeviceAuthContext(c, req)
		assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err), name)
	}
	_, body := e.adminGet(t, "/metrics")
	for _, series := range []string{
		`iot_device_auth_context_lookups_total{result="found"} 3`,
		`iot_device_auth_context_lookups_total{result="not_found"} 4`,
		`iot_device_internal_calls_total{caller="connector",` +
			`method="/iot.device.v1.InternalService/ResolveDeviceAuthContext",result="allowed"} 7`,
		`iot_device_internal_calls_total{caller="pki",` +
			`method="/iot.device.v1.InternalService/ResolveDeviceAuthContext",result="denied"} 1`,
		`iot_device_internal_calls_total{caller="unknown",` +
			`method="/iot.device.v1.InternalService/ResolveDeviceAuthContext",result="denied"} 1`,
		`iot_device_internal_calls_total{caller="pki",` +
			`method="/iot.device.v1.InternalService/ResolveDeviceIdentity",result="allowed"} 5`,
	} {
		assert.Contains(t, body, series)
	}
}

// scopeFixture 是范围快照测试的数据集：部门 A（下级 A1）、部门 B 与本人创建的设备，静态分组含 A1 与 B 的设备，
// 动态分组按标签选中 A 与 B 的设备；另有他租户的同名设备。
type scopeFixture struct {
	tenant, product, deptA, deptA1, deptB uuid.UUID
	selfID                                string
	byName                                map[string]*devicev1.Device
	static, dynamic                       *devicev1.DeviceGroup
	admin                                 context.Context
}

func (e *internalEnv) newScopeFixture(t *testing.T) *scopeFixture {
	t.Helper()
	f := &scopeFixture{
		tenant: idgen.New(), deptA: idgen.New(), deptA1: idgen.New(), deptB: idgen.New(),
		selfID: idgen.New().String(), byName: map[string]*devicev1.Device{},
	}
	e.iam.setChildren(f.deptA.String(), f.deptA1.String())
	f.product = e.putProduct(f.tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	f.admin = e.user(t, f.tenant, "", principal.ScopeAll)
	self := e.user(t, f.tenant, f.selfID, principal.ScopeSelf)
	for _, d := range []struct {
		name string
		org  uuid.UUID
		tag  string
		ctx  context.Context
	}{
		{"dev-a", f.deptA, "x", f.admin},
		{"dev-a1", f.deptA1, "", f.admin},
		{"dev-b", f.deptB, "x", f.admin},
		{"dev-self", uuid.Nil, "", self},
	} {
		f.byName[d.name] = e.create(t, d.ctx, f.product, d.name, func(dv *devicev1.Device) {
			if d.org != uuid.Nil {
				dv.Department = "departments/" + d.org.String()
			}
			if d.tag != "" {
				dv.Tags = map[string]string{"t": d.tag}
			}
		}).GetDevice()
	}
	f.static = e.createGroup(t, f.admin, "static", "")
	_, err := e.groups.AddDeviceGroupDevices(f.admin, &devicev1.AddDeviceGroupDevicesRequest{
		Name: f.static.GetName(), Devices: []string{f.byName["dev-a1"].GetName(), f.byName["dev-b"].GetName()},
	})
	require.NoError(t, err)
	f.dynamic = e.createGroup(t, f.admin, "dynamic", `tags.t="x"`)
	other := idgen.New()
	e.create(t, e.user(t, other, "", principal.ScopeAll), e.putProduct(other, "b2C3d4E5f6G",
		productv1.NodeType_NODE_TYPE_DIRECT), "dev-a")
	return f
}

// snapshots 返回各种范围快照（发起者分别位于部门 A、A1 与本人）。
func (f *scopeFixture) snapshots() map[string]*devicev1.TargetScope {
	return map[string]*devicev1.TargetScope{
		"all": allScope(),
		"org_and_below_a": {
			DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, DepartmentIds: []string{f.deptA.String()},
		},
		"org_a": {DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT, DepartmentIds: []string{f.deptA.String()}},
		"custom_a1_b": {
			DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM, DepartmentIds: []string{f.deptA1.String(), f.deptB.String()},
		},
		"self":        {DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Creator: "user:" + f.selfID},
		"unspecified": {},
		// 不属于任何部门的用户：department_ids 可空，什么都看不到
		"org_and_below_none": {DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW},
	}
}

// visibleNames 是各快照下可见的设备名（排序）。
var visibleNames = map[string][]string{
	"all":                {"dev-a", "dev-a1", "dev-b", "dev-self"},
	"org_and_below_a":    {"dev-a", "dev-a1"},
	"org_a":              {"dev-a"},
	"custom_a1_b":        {"dev-a1", "dev-b"},
	"self":               {"dev-self"},
	"unspecified":        nil,
	"org_and_below_none": nil,
}

// nameOf 返回设备 ID 对应的设备名。
func (f *scopeFixture) nameOf(id string) string {
	for name, d := range f.byName {
		if deviceID(d) == id {
			return name
		}
	}
	return id
}

// resolveAll 以 data 的服务身份逐页解析目标，返回设备名（排序）与剔除数合计。
func (e *internalEnv) resolveAll(t *testing.T, f *scopeFixture, req *devicev1.ResolveDeviceTargetsRequest,
) ([]string, int32, error) {
	t.Helper()
	var (
		names    []string
		excluded int32
	)
	for {
		resp, err := e.resolveTargets(t, req)
		if err != nil {
			return nil, 0, err
		}
		for _, x := range resp.GetTargets() {
			assert.Equal(t, f.product.String(), x.GetProductId())
			assert.Equal(t, f.nameOf(x.GetDeviceId()), x.GetDeviceName())
			names = append(names, x.GetDeviceName())
		}
		excluded += resp.GetExcludedCount()
		if resp.GetNextPageToken() == "" {
			slices.Sort(names)
			return names, excluded, nil
		}
		req.PageToken = resp.GetNextPageToken()
	}
}

// TestResolveDeviceTargetsScopes 覆盖第 6.11 节与 G9 的设备集合部分：四种目标与五种范围快照取交集（快照不能被 DSL 或分组
// 扩大）；device_ids / device_names 剔除不存在、已删除、他租户与不可见的设备并计数；令牌与目标、范围快照绑定；
// 本人范围缺少发起者被拒；分组不存在返回 DEVICE_GROUP_NOT_FOUND；只有白名单内的调用方能调用。
func TestResolveDeviceTargetsScopes(t *testing.T) {
	e := newInternalEnv(t)
	f := e.newScopeFixture(t)
	gone := e.create(t, f.admin, f.product, "dev-gone").GetDevice()
	_, err := e.devices.DeleteDevice(f.admin, &devicev1.DeleteDeviceRequest{Name: gone.GetName()})
	require.NoError(t, err)

	ids := make([]string, 0, len(f.byName)+2)
	names := make([]string, 0, len(f.byName)+2)
	ids = append(ids, idgen.New().String(), deviceID(gone))
	names = append(names, "dev-9999", "dev-gone")
	for _, d := range f.byName {
		ids = append(ids, deviceID(d))
		names = append(names, d.GetDeviceName())
	}
	targets := map[string]func() *devicev1.ResolveDeviceTargetsRequest{
		"filter_all": func() *devicev1.ResolveDeviceTargetsRequest {
			return &devicev1.ResolveDeviceTargetsRequest{
				Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="dev-*"`},
			}
		},
		"device_ids": func() *devicev1.ResolveDeviceTargetsRequest {
			return &devicev1.ResolveDeviceTargetsRequest{Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{
				DeviceIds: &devicev1.DeviceIdList{DeviceIds: ids},
			}}
		},
		"device_names": func() *devicev1.ResolveDeviceTargetsRequest {
			return &devicev1.ResolveDeviceTargetsRequest{Target: &devicev1.ResolveDeviceTargetsRequest_DeviceNames{
				DeviceNames: &devicev1.DeviceNameList{ProductKey: "a1B2c3D4e5F", DeviceNames: names},
			}}
		},
	}
	for scopeName, scope := range f.snapshots() {
		for targetName, build := range targets {
			req := build()
			req.TenantId, req.Scope, req.PageSize = f.tenant.String(), scope, 1
			got, excluded, err := e.resolveAll(t, f, req)
			require.NoError(t, err, "%s/%s", scopeName, targetName)
			assert.Equal(t, visibleNames[scopeName], got, "%s/%s", scopeName, targetName)
			if targetName != "filter_all" {
				assert.Equal(t, int32(len(ids)-len(got)), excluded, "%s/%s：剔除数", scopeName, targetName)
			}
		}
	}

	// 快照不能被目标扩大：部门 A 的快照下，指向部门 B 的 DSL、含 B 的静态分组与动态分组都只返回快照内的设备
	orgA := f.snapshots()["org_and_below_a"]
	for name, tt := range map[string]struct {
		req  *devicev1.ResolveDeviceTargetsRequest
		want []string
	}{
		"dsl_department_b": {
			req: &devicev1.ResolveDeviceTargetsRequest{Target: &devicev1.ResolveDeviceTargetsRequest_Filter{
				Filter: `department="departments/` + f.deptB.String() + `"`,
			}},
		},
		"static_group": {
			req:  &devicev1.ResolveDeviceTargetsRequest{Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: f.static.GetName()}},
			want: []string{"dev-a1"},
		},
		"dynamic_group": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: f.dynamic.GetName()},
			},
			want: []string{"dev-a"},
		},
	} {
		tt.req.TenantId, tt.req.Scope, tt.req.PageSize = f.tenant.String(), orgA, 1
		got, _, err := e.resolveAll(t, f, tt.req)
		require.NoError(t, err, name)
		assert.Equal(t, tt.want, got, name)
	}
	// 静态与动态分组在每种快照下的结果都等于分组成员与该快照可见设备的交集
	members := map[string][]string{"static": {"dev-a1", "dev-b"}, "dynamic": {"dev-a", "dev-b"}}
	groups := map[string]string{"static": f.static.GetName(), "dynamic": f.dynamic.GetName()}
	for scopeName, scope := range f.snapshots() {
		for kind, group := range groups {
			got, _, err := e.resolveAll(t, f, &devicev1.ResolveDeviceTargetsRequest{
				TenantId: f.tenant.String(), Scope: scope, PageSize: 1,
				Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: group},
			})
			require.NoError(t, err, "%s/%s", scopeName, kind)
			var want []string
			for _, name := range members[kind] {
				if slices.Contains(visibleNames[scopeName], name) {
					want = append(want, name)
				}
			}
			assert.Equal(t, want, got, "%s/%s", scopeName, kind)
		}
	}

	// 产品不存在（或属于他租户）时设备名全部剔除
	resp, err := e.resolveTargets(t, &devicev1.ResolveDeviceTargetsRequest{
		TenantId: f.tenant.String(), Scope: allScope(),
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceNames{DeviceNames: &devicev1.DeviceNameList{
			ProductKey: "b2C3d4E5f6G", DeviceNames: []string{"dev-a"},
		}},
	})
	require.NoError(t, err)
	assert.Empty(t, resp.GetTargets())
	assert.Equal(t, int32(1), resp.GetExcludedCount())

	// 错误：令牌与范围快照绑定、本人范围缺少发起者、分组不存在或属于他租户、白名单外的调用方
	first, err := e.resolveTargets(t, &devicev1.ResolveDeviceTargetsRequest{
		TenantId: f.tenant.String(), Scope: orgA, PageSize: 1,
		Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="dev-*"`},
	})
	require.NoError(t, err)
	require.NotEmpty(t, first.GetNextPageToken())
	for name, tt := range map[string]struct {
		req    *devicev1.ResolveDeviceTargetsRequest
		reason string
		svc    *testutil.Signer
	}{
		"token_scope_widened": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: f.tenant.String(), Scope: allScope(), PageSize: 1, PageToken: first.GetNextPageToken(),
				Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="dev-*"`},
			},
			reason: errorx.ReasonInvalidArgument,
		},
		"self_without_creator": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: f.tenant.String(), Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_SELF},
				Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="dev-*"`},
			},
			reason: errorx.ReasonInvalidArgument,
		},
		"group_other_tenant": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: idgen.New().String(), Scope: allScope(),
				Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: f.static.GetName()},
			},
			reason: "DEVICE_GROUP_NOT_FOUND",
		},
		"bad_filter": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: f.tenant.String(), Scope: allScope(),
				Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `nope="x"`},
			},
			reason: errorx.ReasonInvalidArgument,
		},
		"unregistered_service": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: f.tenant.String(), Scope: allScope(),
				Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="dev-*"`},
			},
			reason: errorx.ReasonPermissionDenied, svc: e.rogue,
		},
	} {
		var err error
		if tt.svc != nil {
			_, err = e.internal.ResolveDeviceTargets(serviceCtx(t, tt.svc), tt.req)
		} else {
			_, err = e.resolveTargets(t, tt.req)
		}
		assert.Equal(t, tt.reason, reasonOfErr(err), name)
	}

	// 墓碑产品下未删除的设备照常返回（设备集合只排除已删除的设备，第 6.11 节）
	_, err = e.admin.Exec(t.Context(), `UPDATE device_product_state SET tombstone_time = now(),
product_delete_time = now() WHERE product_id = $1`, f.product)
	require.NoError(t, err)
	for name, req := range map[string]*devicev1.ResolveDeviceTargetsRequest{
		"filter": {Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `product_key="a1B2c3D4e5F"`}},
		"device_names": {Target: &devicev1.ResolveDeviceTargetsRequest_DeviceNames{
			DeviceNames: &devicev1.DeviceNameList{ProductKey: "a1B2c3D4e5F", DeviceNames: names},
		}},
	} {
		req.TenantId, req.Scope = f.tenant.String(), allScope()
		got, _, err := e.resolveAll(t, f, req)
		require.NoError(t, err, name)
		assert.Equal(t, visibleNames["all"], got, "墓碑产品：%s", name)
	}

	// 调用方白名单的真实计数：data 的每次调用都计为 allowed（含业务错误），未登记服务被拒一次
	_, body := e.adminGet(t, "/metrics")
	const method = `method="/iot.device.v1.InternalService/ResolveDeviceTargets"`
	assert.InDelta(t, float64(e.dataTargetCalls),
		metricValue(t, body, `iot_device_internal_calls_total{caller="data",`+method+`,result="allowed"}`), 0)
	assert.InDelta(t, 1.0,
		metricValue(t, body, `iot_device_internal_calls_total{caller="unknown",`+method+`,result="denied"}`), 0)
}

// TestResolveDeviceIdentityScopes 覆盖第 6.12 节与 G9 的设备身份部分：五种范围快照下只有可见的设备返回身份，其余（含
// 他租户）一律 DEVICE_NOT_FOUND；同名设备删除后重建时返回新的 device_id；本人范围缺少发起者被拒；只有 pki 能调用。
func TestResolveDeviceIdentityScopes(t *testing.T) {
	e := newInternalEnv(t)
	f := e.newScopeFixture(t)
	for scopeName, scope := range f.snapshots() {
		for name, d := range f.byName {
			resp, err := e.identity(t, f.tenant, "a1B2c3D4e5F", name, scope)
			if slices.Contains(visibleNames[scopeName], name) {
				require.NoError(t, err, "%s/%s", scopeName, name)
				assert.Equal(t, deviceID(d), resp.GetDeviceId())
				assert.Equal(t, f.product.String(), resp.GetProductId())
				assert.False(t, resp.GetDisabled())
				continue
			}
			assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err), "%s/%s", scopeName, name)
		}
	}
	_, err := e.identity(t, idgen.New(), "a1B2c3D4e5F", "dev-a", allScope())
	assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err), "产品属于其他租户")
	_, err = e.identity(t, f.tenant, "a1B2c3D4e5F", "dev-a",
		&devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_SELF})
	assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err))

	_, err = e.devices.DeleteDevice(f.admin, &devicev1.DeleteDeviceRequest{Name: f.byName["dev-a"].GetName()})
	require.NoError(t, err)
	recreated := e.create(t, f.admin, f.product, "dev-a").GetDevice()
	resp, err := e.identity(t, f.tenant, "a1B2c3D4e5F", "dev-a", allScope())
	require.NoError(t, err)
	assert.Equal(t, deviceID(recreated), resp.GetDeviceId(), "同名重建后返回新设备的 ID")
	assert.NotEqual(t, deviceID(f.byName["dev-a"]), resp.GetDeviceId())

	_, err = e.internal.ResolveDeviceIdentity(serviceCtx(t, e.connector), &devicev1.ResolveDeviceIdentityRequest{
		TenantId: f.tenant.String(), ProductKey: "a1B2c3D4e5F", DeviceName: "dev-a", Scope: allScope(),
	})
	assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err), "只有 pki 能调用")
}

// TestResolveDeviceTargetsPageSize 覆盖第 6.11 节的页大小（T6 验收）：page_size=0 返回 1000 条，1000 不被截断；
// 全量逐页遍历不重不漏。
func TestResolveDeviceTargetsPageSize(t *testing.T) {
	e := newInternalEnv(t)
	tenant := idgen.New()
	e.seedBulk(t, tenant, 2500)
	seen := map[string]bool{}
	req := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: tenant.String(), Scope: allScope(),
		Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="bulk-*"`},
	}
	var sizes []int
	for {
		resp, err := e.internal.ResolveDeviceTargets(serviceCtx(t, e.data), req)
		require.NoError(t, err)
		sizes = append(sizes, len(resp.GetTargets()))
		for _, x := range resp.GetTargets() {
			assert.False(t, seen[x.GetDeviceId()], "不重复")
			seen[x.GetDeviceId()] = true
		}
		if resp.GetNextPageToken() == "" {
			break
		}
		req.PageToken, req.PageSize = resp.GetNextPageToken(), 1000
	}
	assert.Equal(t, []int{1000, 1000, 500}, sizes, "page_size=0 取 1000，1000 不被截断")
	assert.Len(t, seen, 2500)
}

// TestResolveDeviceTargetsSlowQueryIsolation 覆盖第 13 节与 T6 验收的慢查询隔离：两个租户各以超出名额的并发持续发出慢查询
// （北向列表与设备集合解析），第三个租户的 ResolveDeviceTargets 照常成功（查询池满时排队、不被拒）；超出名额的
// 设备集合解析返回 RATE_LIMITED 并计入 iot_device_query_rejections_total{op="targets"}。
func TestResolveDeviceTargetsSlowQueryIsolation(t *testing.T) {
	e := newInternalEnv(t, func(c *conf.Config) { c.QueryDB.MaxConns = 4 })
	noisy := []uuid.UUID{idgen.New(), idgen.New()}
	for _, tenant := range noisy {
		e.seedBulk(t, tenant, 150000)
	}
	quiet := idgen.New()
	product := e.putProduct(quiet, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	dev := e.create(t, e.user(t, quiet, "", principal.ScopeAll), product, "dev-quiet").GetDevice()

	load := startBackground(t)
	var mu sync.Mutex
	codes := map[string]int{}
	record := func(kind string, err error) {
		_, reason, md := errInfo(err)
		mu.Lock()
		codes[kind+":"+reason]++
		mu.Unlock()
		if reason == errorx.ReasonRateLimited {
			load.backoff(md)
		}
	}
	for _, tenant := range noisy {
		userCtx := e.user(t, tenant, "", principal.ScopeAll)
		svcCtx := serviceCtx(t, e.data)
		for range slowWorkers {
			load.Go(func() {
				_, err := e.devices.ListDevices(userCtx, &devicev1.ListDevicesRequest{Filter: slowFilter})
				record("list", err)
			})
			load.Go(func() {
				_, err := e.internal.ResolveDeviceTargets(svcCtx, &devicev1.ResolveDeviceTargetsRequest{
					TenantId: tenant.String(), Scope: allScope(),
					Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: slowFilter},
				})
				record("targets", err)
			})
		}
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return codes["targets:"+errorx.ReasonRateLimited] > 0 && codes["targets:"] > 0 &&
			codes["list:"+errorx.ReasonRateLimited] > 0
	}, 60*time.Second, 50*time.Millisecond, "慢查询已占满两类名额")

	for range 5 {
		ctx, cancel := context.WithTimeout(serviceCtx(t, e.data), 5*time.Second) // 调用方建议的超时
		resp, err := e.internal.ResolveDeviceTargets(ctx, &devicev1.ResolveDeviceTargetsRequest{
			TenantId: quiet.String(), Scope: allScope(),
			Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="dev-*"`},
		})
		cancel()
		require.NoError(t, err, "第三个租户的设备集合解析成功")
		require.Len(t, resp.GetTargets(), 1)
		assert.Equal(t, deviceID(dev), resp.GetTargets()[0].GetDeviceId())
	}
	load.Stop()
	_, body := e.adminGet(t, "/metrics")
	assert.Positive(t, metricValue(t, body, `iot_device_query_rejections_total{op="targets"}`), "超出名额的请求被拒并计数")
	t.Logf("慢查询租户的结果分布：%v", codes)
}

// TestResolveDeviceTargetsStatementTimeout 覆盖查询池的语句超时：超过 query.statement_timeout 返回 TIMEOUT 并计入
// iot_device_query_timeouts_total{op="targets"}。
func TestResolveDeviceTargetsStatementTimeout(t *testing.T) {
	e := newInternalEnv(t, func(c *conf.Config) { c.Query.StatementTimeout = time.Millisecond })
	tenant := idgen.New()
	e.seedBulk(t, tenant, 150000)
	_, err := e.internal.ResolveDeviceTargets(serviceCtx(t, e.data), &devicev1.ResolveDeviceTargetsRequest{
		TenantId: tenant.String(), Scope: allScope(),
		Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: slowFilter},
	})
	code, reason, _ := errInfo(err)
	assert.Equal(t, errorx.CodeDeadlineExceeded, code)
	assert.Equal(t, errorx.ReasonTimeout, reason)
	_, body := e.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_device_query_timeouts_total{op="targets"} 1`)
}

// latencySummary 返回耗时样本的 P50、P99 与最大值。
func latencySummary(samples []time.Duration) string {
	slices.Sort(samples)
	at := func(p float64) time.Duration { return samples[int(p*float64(len(samples)-1))] }
	return fmt.Sprintf("n=%d p50=%s p99=%s max=%s", len(samples), at(0.5), at(0.99), samples[len(samples)-1])
}

// TestInternalLatency 测量三个内部方法经 gRPC 的单次耗时（G8：P99 < 20ms，认证上下文不含冷启动的 DEK 解包，设备集合解析
// 按单页计）：先预热（产品缓存、DEK 缓存与连接池），再在 10 万台设备的租户上顺序调用。只输出测量结果、不对墙钟断言
// （TEST-02），IOT_DEVICE_LATENCY=1 时运行，结果记入改动记录 0068。
func TestInternalLatency(t *testing.T) {
	if os.Getenv("IOT_DEVICE_LATENCY") != "1" {
		t.Skip("设置 IOT_DEVICE_LATENCY=1 运行（约 1 分钟，输出记入改动记录）")
	}
	e := newInternalEnv(t)
	tenant := idgen.New()
	const pk = "a1B2c3D4e5F"
	product := e.putProduct(tenant, pk, productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	reqs := make([]*devicev1.CreateDeviceRequest, 200)
	for i := range reqs {
		reqs[i] = &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
			Product: "products/" + product.String(), DeviceName: fmt.Sprintf("dev-%04d", i),
		}}
	}
	_, err := e.devices.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{Requests: reqs})
	require.NoError(t, err)
	e.seedBulk(t, tenant, 100000)

	const rounds = 2000
	measure := func(name string, call func(i int) error) {
		for i := range 50 { // 预热
			require.NoError(t, call(i), name)
		}
		samples := make([]time.Duration, 0, rounds)
		for i := range rounds {
			start := time.Now()
			require.NoError(t, call(i), name)
			samples = append(samples, time.Since(start))
		}
		t.Logf("%s：%s", name, latencySummary(samples))
	}
	connector, pki, data := serviceCtx(t, e.connector), serviceCtx(t, e.pki), serviceCtx(t, e.data)
	productSv := serviceCtx(t, e.productSv)
	measure("CountProductDevices（200 台）", func(int) error {
		_, err := e.internal.CountProductDevices(productSv, &devicev1.CountProductDevicesRequest{
			TenantId: tenant.String(), ProductId: product.String(),
		})
		return err
	})
	measure("ResolveDeviceAuthContext", func(i int) error {
		_, err := e.internal.ResolveDeviceAuthContext(connector, &devicev1.ResolveDeviceAuthContextRequest{
			ProductKey: pk, DeviceName: fmt.Sprintf("dev-%04d", i%len(reqs)),
		})
		return err
	})
	measure("ResolveDeviceIdentity", func(i int) error {
		_, err := e.internal.ResolveDeviceIdentity(pki, &devicev1.ResolveDeviceIdentityRequest{
			TenantId: tenant.String(), ProductKey: pk, DeviceName: fmt.Sprintf("dev-%04d", i%len(reqs)), Scope: allScope(),
		})
		return err
	})
	for name, req := range map[string]*devicev1.ResolveDeviceTargetsRequest{
		"ResolveDeviceTargets 首页 1000（DSL 前缀）": {
			Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `device_name="bulk-*"`},
		},
		"ResolveDeviceTargets 首页 1000（tags）": {
			Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `tags.k:*`},
		},
		"ResolveDeviceTargets 200 个设备名": {
			Target: &devicev1.ResolveDeviceTargetsRequest_DeviceNames{DeviceNames: &devicev1.DeviceNameList{
				ProductKey: pk, DeviceNames: func() []string {
					out := make([]string, len(reqs))
					for i := range out {
						out[i] = fmt.Sprintf("dev-%04d", i)
					}
					return out
				}(),
			}},
		},
	} {
		req.TenantId, req.Scope = tenant.String(), allScope()
		measure(name, func(int) error {
			resp, err := e.internal.ResolveDeviceTargets(data, req)
			if err == nil && len(resp.GetTargets()) == 0 {
				return fmt.Errorf("%s 没有返回设备", name)
			}
			return err
		})
	}
}

// TestDeviceTargetsCallers 核对真实内部签发方。能按数据范围解析目标不代表能读取认证凭据。
func TestDeviceTargetsCallers(t *testing.T) {
	e := newInternalEnv(t)
	f := e.newScopeFixture(t)
	request := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: f.tenant.String(), Scope: f.snapshots()["org_a"],
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{
			DeviceIds: []string{deviceID(f.byName["dev-a"]), deviceID(f.byName["dev-b"])},
		}},
	}
	for name, signer := range map[string]*testutil.Signer{
		"connector": e.connector, "command": e.command, "push": e.push, "data": e.data, "rule": e.rule, "alarm": e.alarm,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := serviceCtx(t, signer)
			got, err := e.internal.ResolveDeviceTargets(ctx, request)
			require.NoError(t, err)
			require.Len(t, got.GetTargets(), 1)
			assert.Equal(t, "dev-a", got.GetTargets()[0].GetDeviceName())
			assert.Equal(t, deviceID(f.byName["dev-a"]), got.GetTargets()[0].GetDeviceId())
			assert.Equal(t, int32(1), got.GetExcludedCount())
			if name != "connector" {
				_, err := e.internal.ResolveDeviceAuthContext(ctx, &devicev1.ResolveDeviceAuthContextRequest{
					ProductKey: "a1B2c3D4e5F", DeviceName: "dev-a",
				})
				assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err))
			}
		})
	}
}
