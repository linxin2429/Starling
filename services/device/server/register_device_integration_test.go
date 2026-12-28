//go:build integration

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/conf"
)

// 本文件是设备服务（T2）的模块内装配集成测试：经 gRPC 走通 DeviceService 全部方法，并在库与 outbox 中核对密文、事件与审计；
// 数据范围与 BOLA 的矩阵（G9 的设备部分）；查询池与按租户并发的慢查询隔离；查询超时。

// devEnv 是设备服务集成测试的环境：运行中的 device、超级用户连接与设备服务客户端。
type devEnv struct {
	*testEnv
	admin   *pgx.Conn
	devices devicev1.DeviceServiceClient
}

func newDevEnv(t *testing.T, mutate ...func(c *conf.Config)) *devEnv {
	t.Helper()
	e := startServer(t, mutate...)
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, e.db.Database.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	return &devEnv{testEnv: e, admin: admin, devices: devicev1.NewDeviceServiceClient(e.conn)}
}

// as 返回以主体 p（经 apigw 签发的内部令牌）调用的 context。
func (e *devEnv) as(t *testing.T, p *principal.Principal) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, e.apigw.Token(t, p))
}

// user 返回租户内拥有设备全部权限、数据范围为 scope 的用户主体（id 为空时随机）。
func (e *devEnv) user(t *testing.T, tenant uuid.UUID, id string, scope principal.DataScope, orgs ...uuid.UUID,
) context.Context {
	t.Helper()
	if id == "" {
		id = idgen.New().String()
	}
	p := &principal.Principal{
		Type: principal.TypeUser, ID: id, TenantID: tenant.String(), Roles: []string{"device_admin"}, DataScope: scope,
	}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, o.String())
	}
	return e.as(t, p)
}

// putProduct 在替身 product 中登记产品，返回产品 ID。
func (e *devEnv) putProduct(tenant uuid.UUID, key string, nt productv1.NodeType) uuid.UUID {
	id := idgen.New()
	e.product.put(&productv1.ProductConfig{
		TenantId: tenant.String(), ProductId: id.String(), ProductKey: key, NodeType: nt, Revision: 1,
	})
	return id
}

// outbox 返回租户 tenant 的 outbox 记录 subject（按写入顺序）。
func (e *devEnv) outbox(t *testing.T, tenant uuid.UUID) []string {
	t.Helper()
	rows, err := e.admin.Query(t.Context(), `SELECT subject FROM mq_outbox WHERE tenant_id = $1 ORDER BY created_at, id`,
		tenant)
	require.NoError(t, err)
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return out
}

// errInfo 返回 gRPC 错误的类别、reason 与 metadata。
func errInfo(err error) (errorx.Code, string, map[string]string) {
	if err == nil {
		return errorx.CodeOK, "", nil
	}
	xe := grpcx.FromError(err)
	var e *errorx.Error
	if !errors.As(xe, &e) {
		return errorx.CodeOf(xe), errorx.ReasonOf(xe), nil
	}
	return e.Code(), e.Reason(), e.Metadata()
}

func reasonOfErr(err error) string {
	_, r, _ := errInfo(err)
	return r
}

// create 以调用上下文 ctx 创建一台设备，返回设备与明文密钥。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *devEnv) create(t *testing.T, ctx context.Context, product uuid.UUID, name string,
	mutate ...func(*devicev1.Device),
) *devicev1.CreateDeviceResponse {
	t.Helper()
	d := &devicev1.Device{Product: "products/" + product.String(), DeviceName: name}
	for _, m := range mutate {
		m(d)
	}
	resp, err := e.devices.CreateDevice(ctx, &devicev1.CreateDeviceRequest{Device: d})
	require.NoError(t, err)
	return resp
}

// deviceRow 是超级用户读取的设备行（核对 BOLA 不变量与密文）：含决定归属与可见性的部门、创建者与标签。
type deviceRow struct {
	Revision, CredentialRevision int64
	Enabled, Deleted             bool
	DisplayName                  string
	Cipher                       []byte
	OrgID, CreatedBy, Tags       string
}

func (e *devEnv) row(t *testing.T, name string) deviceRow {
	t.Helper()
	var r deviceRow
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT revision, credential_revision, enabled, deleted_at IS NOT NULL,
display_name, secret_cipher, COALESCE(org_id::text, ''), created_by, COALESCE(tags::text, '') FROM device WHERE id = $1`,
		strings.TrimPrefix(name, "devices/")).
		Scan(&r.Revision, &r.CredentialRevision, &r.Enabled, &r.Deleted, &r.DisplayName, &r.Cipher, &r.OrgID,
			&r.CreatedBy, &r.Tags))
	return r
}

func isBase62(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
			return false
		}
	}
	return true
}

// TestDeviceServiceFlow 经 gRPC 走通 DeviceService 的全部方法（G1、G2、G3 的非墓碑部分），并核对库中只有密文、每类写操作在
// 同一事务内写出约定的事件与审计（outbox 断言）。
func TestDeviceServiceFlow(t *testing.T) {
	e := newDevEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)

	created := e.create(t, ctx, product, "dev-0001", func(d *devicev1.Device) {
		d.DisplayName, d.Tags = "客厅", map[string]string{"region": "sh"}
		d.Location = &commonv1.GeoLocation{Longitude: 120.5, Latitude: 30.25}
	})
	dev, secret := created.GetDevice(), created.GetDeviceSecret()
	assert.Len(t, secret, 32)
	assert.True(t, isBase62(secret), "32 位 base62")
	assert.Equal(t, devicev1.Device_STATE_INACTIVE, dev.GetState())
	assert.Equal(t, "a1B2c3D4e5F", dev.GetProductKey())
	assert.Equal(t, commonv1.CoordinateSystem_COORDINATE_SYSTEM_WGS84, dev.GetLocation().GetCoordinateSystem(),
		"未指定坐标系按 WGS-84")
	r := e.row(t, dev.GetName())
	assert.NotEmpty(t, r.Cipher)
	assert.NotContains(t, string(r.Cipher), secret, "库中只有密文")
	steps := &outboxSteps{e: e, tenant: tenant}
	steps.expect(t, "create", "dom.device.device.changed", "audit.device.device.created", "dom.device.device.updated")

	got, err := e.devices.GetDevice(ctx, &devicev1.GetDeviceRequest{Name: dev.GetName()})
	require.NoError(t, err)
	assert.Equal(t, dev.GetEtag(), got.GetEtag())
	for i := range got.ProtoReflect().Descriptor().Fields().Len() {
		assert.NotContains(t, string(got.ProtoReflect().Descriptor().Fields().Get(i).Name()), "secret",
			"Device 资源不含密钥字段")
	}

	// PATCH：只带单个字段、etag 校验、相同取值幂等
	updated, err := e.devices.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device:     &devicev1.Device{Name: dev.GetName(), Tags: map[string]string{"region": "bj"}, Etag: dev.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"tags"}},
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"region": "bj"}, updated.GetTags())
	assert.Equal(t, "客厅", updated.GetDisplayName(), "掩码外的字段不变")
	_, err = e.devices.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: dev.GetName(), DisplayName: "x", Etag: dev.GetEtag()},
	})
	assert.Equal(t, errorx.ReasonConflict, reasonOfErr(err), "旧 etag")
	same, err := e.devices.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: dev.GetName(), DisplayName: "客厅"},
	})
	require.NoError(t, err)
	assert.Equal(t, updated.GetEtag(), same.GetEtag(), "相同取值不改变 etag")
	_, err = e.devices.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device:     &devicev1.Device{Name: dev.GetName(), Tags: map[string]string{"sys_x": "1"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"tags"}},
	})
	_, _, meta := errInfo(err)
	assert.Equal(t, "reserved_key", meta["field.device.tags.sys_x"])
	_, err = e.devices.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: dev.GetName()}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"device_name"}},
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err), "掩码白名单")
	steps.expect(t, "update（冲突、无变化与被拒的 PATCH 没有审计）", "audit.device.device.updated", "dom.device.device.updated")

	// 禁用、启用（已是目标状态时无写入）、重置与查看
	disabled, err := e.devices.DisableDevice(ctx, &devicev1.DisableDeviceRequest{Name: dev.GetName()})
	require.NoError(t, err)
	assert.Equal(t, devicev1.Device_STATE_DISABLED, disabled.GetState())
	again, err := e.devices.DisableDevice(ctx, &devicev1.DisableDeviceRequest{Name: dev.GetName()})
	require.NoError(t, err)
	assert.Equal(t, disabled.GetEtag(), again.GetEtag(), "禁用已禁用的设备是无操作")
	steps.expect(t, "disable", "dom.device.device.changed", "dom.device.device.access_revoked",
		"audit.device.device.disabled", "dom.device.device.updated")
	_, err = e.devices.EnableDevice(ctx, &devicev1.EnableDeviceRequest{Name: dev.GetName()})
	require.NoError(t, err)
	steps.expect(t, "enable", "dom.device.device.changed", "audit.device.device.enabled", "dom.device.device.updated")
	reset, err := e.devices.ResetDeviceSecret(ctx, &devicev1.ResetDeviceSecretRequest{Name: dev.GetName()})
	require.NoError(t, err)
	assert.NotEqual(t, secret, reset.GetDeviceSecret())
	assert.Equal(t, int64(2), e.row(t, dev.GetName()).CredentialRevision)
	steps.expect(t, "reset", "dom.device.device.changed", "dom.device.device.access_revoked",
		"audit.device.device.secret_reset")
	revealed, err := e.devices.RevealDeviceSecret(ctx, &devicev1.RevealDeviceSecretRequest{Name: dev.GetName()})
	require.NoError(t, err)
	assert.Equal(t, reset.GetDeviceSecret(), revealed.GetDeviceSecret(), "重置后查看得到新值")
	steps.expect(t, "reveal", "audit.device.device.secret_revealed")

	second := e.create(t, ctx, product, "dev-0002")
	steps.expect(t, "create", "dom.device.device.changed", "audit.device.device.created", "dom.device.device.updated")
	batch, err := e.devices.BatchRevealDeviceSecrets(ctx, &devicev1.BatchRevealDeviceSecretsRequest{
		Names: []string{second.GetDevice().GetName(), dev.GetName()},
	})
	require.NoError(t, err)
	require.Len(t, batch.GetSecrets(), 2)
	assert.Equal(t, second.GetDeviceSecret(), batch.GetSecrets()[0].GetDeviceSecret(), "按请求顺序")
	assert.Equal(t, "dev-0001", batch.GetSecrets()[1].GetDeviceName())
	steps.expect(t, "batch reveal（每台一条）", "audit.device.device.secret_revealed",
		"audit.device.device.secret_revealed")

	require.NoError(t, func() error {
		_, err := e.devices.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: dev.GetName()})
		return err
	}())
	steps.expect(t, "delete", "dom.device.device.deleted", "dom.device.device.changed",
		"dom.device.device.access_revoked", "audit.device.device.deleted", "dom.device.device.updated")
	_, err = e.devices.GetDevice(ctx, &devicev1.GetDeviceRequest{Name: dev.GetName()})
	assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err))
	assert.Empty(t, e.row(t, dev.GetName()).Cipher, "删除后不再有密文")
	recreated := e.create(t, ctx, product, "dev-0001")
	assert.NotEqual(t, dev.GetName(), recreated.GetDevice().GetName(), "删除后同名可再创建且 deviceId 不同")
	steps.expect(t, "recreate", "dom.device.device.changed", "audit.device.device.created", "dom.device.device.updated")
}

// outboxSteps 逐步核对租户新增的 outbox 记录：同一事务内的记录不保证顺序，按多重集合比较。
type outboxSteps struct {
	e      *devEnv
	tenant uuid.UUID
	seen   int
}

func (s *outboxSteps) expect(t *testing.T, step string, want ...string) {
	t.Helper()
	rows := s.e.outbox(t, s.tenant)
	assert.ElementsMatch(t, want, rows[s.seen:], step)
	s.seen = len(rows)
}

// TestDeviceCreateRules 覆盖创建的拒绝路径：产品不存在、他租户产品、节点类型、墓碑、同名（含并发）、批量的原子性。
func TestDeviceCreateRules(t *testing.T) {
	e := newDevEnv(t)
	tenant := idgen.New()
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	direct := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	others := map[productv1.NodeType]uuid.UUID{}
	for i, nt := range []productv1.NodeType{
		productv1.NodeType_NODE_TYPE_GATEWAY, productv1.NodeType_NODE_TYPE_SUB_DEVICE,
		productv1.NodeType_NODE_TYPE_EDGE, productv1.NodeType_NODE_TYPE_VIDEO,
	} {
		others[nt] = e.putProduct(tenant, fmt.Sprintf("nodeType%02d", i), nt)
	}
	foreign := e.putProduct(idgen.New(), "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_DIRECT)

	createErr := func(product uuid.UUID, name string) error {
		_, err := e.devices.CreateDevice(ctx, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
			Product: "products/" + product.String(), DeviceName: name,
		}})
		return err
	}
	require.NoError(t, createErr(others[productv1.NodeType_NODE_TYPE_GATEWAY], "gw-0001"))
	require.NoError(t, createErr(others[productv1.NodeType_NODE_TYPE_SUB_DEVICE], "sub-0001"))
	for _, nt := range []productv1.NodeType{productv1.NodeType_NODE_TYPE_EDGE, productv1.NodeType_NODE_TYPE_VIDEO} {
		_, reason, meta := errInfo(createErr(others[nt], "x-0001"))
		assert.Equal(t, "DEVICE_NODE_TYPE_UNSUPPORTED", reason)
		assert.NotEmpty(t, meta["node_type"])
	}
	assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", reasonOfErr(createErr(idgen.New(), "dev-0001")))
	assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", reasonOfErr(createErr(foreign, "dev-0001")), "他租户的产品")
	_, err := e.devices.CreateDevice(ctx, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{DeviceName: "dev-0001"}})
	assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err), "product 必填由 biz 判定")

	// 并发创建同名设备只有一个成功
	const workers = 6
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() { errs[i] = createErr(direct, "dev-race") })
	}
	wg.Wait()
	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
			continue
		}
		assert.Equal(t, "DEVICE_NAME_DUPLICATED", reasonOfErr(err))
	}
	assert.Equal(t, 1, ok)

	// 批量：任一失败全部不创建，冲突以第一个冲突的名字报告
	before := len(e.outbox(t, tenant))
	req := func(name string) *devicev1.CreateDeviceRequest {
		return &devicev1.CreateDeviceRequest{Device: &devicev1.Device{Product: "products/" + direct.String(), DeviceName: name}}
	}
	foreignReq := req("batch-01")
	foreignReq.Device.Product = "products/" + foreign.String()
	_, err = e.devices.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{
		Requests: []*devicev1.CreateDeviceRequest{foreignReq},
	})
	code, reason, _ := errInfo(err)
	assert.Equal(t, errorx.CodeNotFound, code)
	assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", reason)
	assert.Len(t, e.outbox(t, tenant), before)
	_, err = e.devices.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{
		Requests: []*devicev1.CreateDeviceRequest{req("batch-01"), req("dev-race"), req("batch-02")},
	})
	_, reason, meta := errInfo(err)
	assert.Equal(t, "DEVICE_NAME_DUPLICATED", reason)
	assert.Equal(t, "dev-race", meta["device_name"])
	assert.Len(t, e.outbox(t, tenant), before, "整批回滚，没有事件与审计")
	_, err = e.devices.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{
		Requests: []*devicev1.CreateDeviceRequest{req("batch-01"), req("batch-01")},
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err), "请求内重名")
	inner := req("batch-03")
	inner.RequestId = idgen.New().String()
	_, err = e.devices.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{
		Requests: []*devicev1.CreateDeviceRequest{inner},
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err), "内层 request_id 必须为空")
	resp, err := e.devices.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{
		Requests: []*devicev1.CreateDeviceRequest{req("batch-02"), req("batch-01")},
	})
	require.NoError(t, err)
	assert.Equal(t, "batch-02", resp.GetDevices()[0].GetDevice().GetDeviceName(), "按请求顺序")
	assert.Len(t, resp.GetDevices()[1].GetDeviceSecret(), 32)

	// 产品已有墓碑：建设备返回 DEVICE_PRODUCT_NOT_FOUND
	_, err = e.admin.Exec(t.Context(), `UPDATE device_product_state SET tombstone_time = now(), product_delete_time = now()
WHERE product_id = $1`, direct)
	require.NoError(t, err)
	assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", reasonOfErr(createErr(direct, "dev-after-tombstone")))
}

// quotaState 是租户的设备行数、outbox 记录数与用量表中的设备数（超级用户读取）。
type quotaState struct{ devices, outbox, usage int }

func (e *devEnv) quotaState(t *testing.T, tenant uuid.UUID) quotaState {
	t.Helper()
	var s quotaState
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT
  (SELECT count(*) FROM device WHERE tenant_id = $1 AND deleted_at IS NULL),
  (SELECT count(*) FROM mq_outbox WHERE tenant_id = $1),
  (SELECT COALESCE(max(device_count), 0) FROM device_tenant_usage WHERE tenant_id = $1)`, tenant).
		Scan(&s.devices, &s.outbox, &s.usage))
	return s
}

// TestDeviceQuota 经 gRPC 核对设备数配额与用量（D16）：单台创建、批量创建与删除使 device_count 分别 +1、+n、-1；超出配额的
// 单台与批量创建返回 QUOTA_EXCEEDED，同一事务内已写入的设备、事件与审计全部回滚，用量不变；删除一台后可以再建。
func TestDeviceQuota(t *testing.T) {
	e := newDevEnv(t, func(c *conf.Config) { c.Quota.DevicesPerTenant = 3 })
	tenant := idgen.New()
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	batch := func(names ...string) error {
		reqs := make([]*devicev1.CreateDeviceRequest, len(names))
		for i, n := range names {
			reqs[i] = &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
				Product: "products/" + product.String(), DeviceName: n,
			}}
		}
		_, err := e.devices.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{Requests: reqs})
		return err
	}

	first := e.create(t, ctx, product, "dev-0001").GetDevice()
	assert.Equal(t, 1, e.quotaState(t, tenant).usage, "单台创建 +1")
	require.NoError(t, batch("dev-0002", "dev-0003"))
	full := e.quotaState(t, tenant)
	assert.Equal(t, 3, full.usage, "批量创建 +n")
	assert.Equal(t, 3, full.devices)

	_, err := e.devices.CreateDevice(ctx, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
		Product: "products/" + product.String(), DeviceName: "dev-0004",
	}})
	_, reason, md := errInfo(err)
	assert.Equal(t, errorx.ReasonQuotaExceeded, reason)
	assert.Equal(t, "devices_per_tenant", md["quota"])
	assert.Equal(t, full, e.quotaState(t, tenant), "单台超额：设备、outbox 与用量不变")
	_, reason, _ = errInfo(batch("dev-0005", "dev-0006"))
	assert.Equal(t, errorx.ReasonQuotaExceeded, reason)
	assert.Equal(t, full, e.quotaState(t, tenant), "批量超额：整批回滚，用量不变")

	_, err = e.devices.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: first.GetName()})
	require.NoError(t, err)
	after := e.quotaState(t, tenant)
	assert.Equal(t, 2, after.usage, "删除 -1")
	assert.Equal(t, 2, after.devices)
	e.create(t, ctx, product, "dev-0004")
	assert.Equal(t, 3, e.quotaState(t, tenant).usage, "删除后可以再建")
}

// TestDeviceSecretPrincipals 覆盖查看密钥的主体限制：应用主体被鉴权拒绝、平台管理员代租户查看与批量查看在 biz 中被拒；
// 应用主体可以重置密钥。
func TestDeviceSecretPrincipals(t *testing.T) {
	e := newDevEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	appCtx := e.as(t, &principal.Principal{
		Type: principal.TypeApp, ID: idgen.New().String(), TenantID: tenant.String(), Roles: []string{"device_admin"},
		Scopes: []string{"device:*:*"}, DataScope: principal.ScopeAll,
	})
	dev := e.create(t, appCtx, product, "dev-0001").GetDevice()
	_, err := e.devices.ResetDeviceSecret(appCtx, &devicev1.ResetDeviceSecretRequest{Name: dev.GetName()})
	require.NoError(t, err, "应用主体可以重置密钥")
	_, err = e.devices.RevealDeviceSecret(appCtx, &devicev1.RevealDeviceSecretRequest{Name: dev.GetName()})
	assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err), "应用主体查看被拒")

	delegated := e.as(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.New().String(), TenantID: tenant.String(),
		HomeTenantID: idgen.New().String(), PlatformAdmin: true, Roles: []string{"device_admin"},
		DataScope: principal.ScopeAll,
	})
	before := len(e.outbox(t, tenant))
	_, err = e.devices.RevealDeviceSecret(delegated, &devicev1.RevealDeviceSecretRequest{Name: dev.GetName()})
	assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err), "代租户主体查看被拒")
	_, err = e.devices.BatchRevealDeviceSecrets(delegated, &devicev1.BatchRevealDeviceSecretsRequest{
		Names: []string{dev.GetName()},
	})
	assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err), "代租户主体批量查看被拒")
	assert.Len(t, e.outbox(t, tenant), before, "没有审计")
}

// TestDeviceListDSL 覆盖 DSL 列表：示例条件的结果、DSL 错误映射、分页令牌绑定条件与排序、截断计数与 skip。
func TestDeviceListDSL(t *testing.T) {
	e := newDevEnv(t)
	tenant := idgen.New()
	p1 := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	p2 := e.putProduct(tenant, "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	tagged := func(region string) func(*devicev1.Device) {
		return func(d *devicev1.Device) { d.Tags = map[string]string{"region": region} }
	}
	target := e.create(t, ctx, p1, "dev-online", tagged("sh")).GetDevice()
	e.create(t, ctx, p1, "dev-offline", tagged("sh"))
	e.create(t, ctx, p2, "dev-other", tagged("sh"))
	e.create(t, ctx, p1, "dev-bj", tagged("bj"))
	_, err := e.admin.Exec(t.Context(), `UPDATE device SET activate_time = now() WHERE id = $1`,
		strings.TrimPrefix(target.GetName(), "devices/"))
	require.NoError(t, err)
	_, err = e.admin.Exec(t.Context(), `INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch,
change_time, created_by, updated_by) VALUES ($1, $2, $3, 'online', 1, now(), 's', 's')`, idgen.New(), tenant,
		strings.TrimPrefix(target.GetName(), "devices/"))
	require.NoError(t, err)

	list, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{
		Filter: `product_key="a1B2c3D4e5F" AND tags.region="sh" AND state=STATE_ONLINE`,
	})
	require.NoError(t, err)
	require.Len(t, list.GetDevices(), 1)
	assert.Equal(t, target.GetName(), list.GetDevices()[0].GetName())
	assert.Equal(t, devicev1.Device_STATE_ONLINE, list.GetDevices()[0].GetState())
	assert.Equal(t, devicev1.DeviceConnectivity_STATE_ONLINE, list.GetDevices()[0].GetConnectivity().GetState())
	assert.Equal(t, int32(1), list.GetTotalSize())
	assert.False(t, list.GetTotalSizeTruncated())

	for src, want := range map[string]string{
		`state="STATE_ONLINE"`:                           "value_invalid at 6",
		`firmware_version<"1.2"`:                         "field_unavailable at 0",
		`group="deviceGroups/` + uuid.Nil.String() + `"`: "group_not_found at 0",
		`serial="x"`:                                     "unknown_field at 0",
	} {
		_, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{Filter: src})
		_, reason, meta := errInfo(err)
		assert.Equal(t, errorx.ReasonInvalidArgument, reason, src)
		assert.Equal(t, want, meta["field.filter"], src)
	}
	_, err = e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{OrderBy: "device_name"})
	assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err))

	// 键集分页：令牌绑定规范化条件与排序（同义写法的令牌通用），条件变化后旧令牌失效
	page1, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{PageSize: 2, Filter: `tags.region:*`})
	require.NoError(t, err)
	require.Len(t, page1.GetDevices(), 2)
	assert.Equal(t, int32(4), page1.GetTotalSize())
	page2, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{
		PageSize: 2, Filter: `tags.region : *`, PageToken: page1.GetNextPageToken(),
	})
	require.NoError(t, err)
	require.Len(t, page2.GetDevices(), 2)
	assert.Empty(t, page2.GetNextPageToken())
	seen := make([]string, 0, 4)
	for _, d := range slices.Concat(page1.GetDevices(), page2.GetDevices()) {
		seen = append(seen, d.GetDeviceName())
	}
	assert.Equal(t, []string{"dev-bj", "dev-other", "dev-offline", "dev-online"}, seen, "create_time 降序，不重叠")
	_, err = e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{
		PageSize: 2, Filter: `tags.region="sh"`, PageToken: page1.GetNextPageToken(),
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err), "条件变化后旧令牌失效")
	asc, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{OrderBy: "create_time", Skip: 1, PageSize: 1})
	require.NoError(t, err)
	assert.Equal(t, "dev-offline", asc.GetDevices()[0].GetDeviceName(), "升序 + skip")
	assert.NotEmpty(t, asc.GetNextPageToken())
}

// scopeDevice 是数据范围矩阵中的一台设备。
type scopeDevice struct {
	name    string // 设备名
	org     uuid.UUID
	creator context.Context
	ref     string // 资源名（创建后填写）
}

// TestDeviceDataScopeMatrix 覆盖 G9 的设备部分：五种数据范围（全部、本部门及下级、本部门、自定义、本人）下的列表、详情、
// 写操作与批量查看；不可见的设备一律 DEVICE_NOT_FOUND，写操作的 BOLA 用例断言属主数据、revision 与 outbox 都不变；
// 他租户的主体看不到任何设备。
func TestDeviceDataScopeMatrix(t *testing.T) {
	e := newDevEnv(t)
	tenant := idgen.New()
	deptA, deptA1, deptB := idgen.New(), idgen.New(), idgen.New()
	e.iam.setChildren(deptA.String(), deptA1.String())
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	admin := e.user(t, tenant, "", principal.ScopeAll)
	selfID := idgen.New().String()
	self := e.user(t, tenant, selfID, principal.ScopeSelf)
	devices := []*scopeDevice{
		{name: "dev-a", org: deptA, creator: admin},
		{name: "dev-a1", org: deptA1, creator: admin},
		{name: "dev-b", org: deptB, creator: admin},
		{name: "dev-none", creator: admin},
		{name: "dev-self", creator: self},
	}
	for _, d := range devices {
		resp := e.create(t, d.creator, product, d.name, func(pb *devicev1.Device) {
			if d.org != uuid.Nil {
				pb.Department = "departments/" + d.org.String()
			}
		})
		d.ref = resp.GetDevice().GetName()
	}
	t.Run("有全部数据范围但只可读分组", func(t *testing.T) {
		reader := e.as(t, &principal.Principal{
			Type: principal.TypeUser, ID: idgen.NewString(), TenantID: tenant.String(),
			Roles: []string{"group_reader"}, DataScope: principal.ScopeAll,
		})
		groups := devicev1.NewDeviceGroupServiceClient(e.conn)
		_, err := groups.ListDeviceGroups(reader, &devicev1.ListDeviceGroupsRequest{})
		require.NoError(t, err)
		got, err := e.devices.GetDevice(reader, &devicev1.GetDeviceRequest{Name: devices[0].ref})
		code, _, _ := errInfo(err)
		assert.Equal(t, errorx.CodePermissionDenied, code)
		assert.Nil(t, got)
		list, err := e.devices.ListDevices(reader, &devicev1.ListDevicesRequest{})
		code, _, _ = errInfo(err)
		assert.Equal(t, errorx.CodePermissionDenied, code)
		assert.Nil(t, list)
	})

	// dept 是调用方自己范围内的部门：越权更新尝试把设备移到这里
	users := []struct {
		name    string
		ctx     context.Context
		dept    uuid.UUID
		visible []string
	}{
		{"all", admin, deptA, []string{"dev-a", "dev-a1", "dev-b", "dev-none", "dev-self"}},
		{"org_and_below", e.user(t, tenant, "", principal.ScopeOrgAndBelow, deptA), deptA, []string{"dev-a", "dev-a1"}},
		{"org", e.user(t, tenant, "", principal.ScopeOrg, deptA), deptA, []string{"dev-a"}},
		{"custom", e.user(t, tenant, "", principal.ScopeCustom, deptB, deptA1), deptB, []string{"dev-a1", "dev-b"}},
		{"self", self, deptB, []string{"dev-self"}},
		{"other_tenant", e.user(t, idgen.New(), "", principal.ScopeAll), deptA, nil},
		// 未指定范围没有可用的部门（指定任何部门都在读取设备之前以 DEVICE_DEPARTMENT_INVALID 拒绝），越权更新不带部门
		{"unspecified", e.user(t, tenant, "", principal.ScopeUnspecified), uuid.Nil, nil},
	}
	for _, u := range users {
		t.Run(u.name, func(t *testing.T) {
			list, err := e.devices.ListDevices(u.ctx, &devicev1.ListDevicesRequest{PageSize: 100})
			require.NoError(t, err)
			var got []string
			for _, d := range list.GetDevices() {
				got = append(got, d.GetDeviceName())
			}
			slices.Sort(got)
			assert.Equal(t, u.visible, got, "列表只含可见设备")
			assert.Equal(t, int32(len(u.visible)), list.GetTotalSize())

			rows := map[string]deviceRow{}
			for _, d := range devices {
				rows[d.name] = e.row(t, d.ref)
			}
			before := e.outbox(t, tenant)
			for _, d := range devices {
				visible := slices.Contains(u.visible, d.name)
				_, err := e.devices.GetDevice(u.ctx, &devicev1.GetDeviceRequest{Name: d.ref})
				if visible {
					require.NoError(t, err, d.name)
					continue
				}
				assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err), d.name)
				for op, call := range bolaWrites(e.devices, d.ref, u.dept) {
					assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(call(u.ctx)), d.name+" "+op)
				}
			}
			for _, d := range devices {
				assert.Equal(t, rows[d.name], e.row(t, d.ref), "属主数据与 revision 不变："+d.name)
			}
			assert.Equal(t, before, e.outbox(t, tenant), "没有事件与审计")
			if len(u.visible) < len(devices) {
				names := []string{devices[0].ref, devices[1].ref, devices[2].ref, devices[3].ref, devices[4].ref}
				_, err := e.devices.BatchRevealDeviceSecrets(u.ctx, &devicev1.BatchRevealDeviceSecretsRequest{Names: names})
				assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err), "批量查看中有不可见设备时整体拒绝")
				assert.Equal(t, before, e.outbox(t, tenant), "批量查看被拒时没有审计")
			}
		})
	}

	// 部门规则：部门类范围的调用方必须指定范围内的部门；本人范围可以用 * 清空部门
	orgUser := e.user(t, tenant, "", principal.ScopeOrgAndBelow, deptA)
	_, err := e.devices.CreateDevice(orgUser, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
		Product: "products/" + product.String(), DeviceName: "dev-x1",
	}})
	assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", reasonOfErr(err), "部门类范围必须指定部门")
	_, err = e.devices.CreateDevice(orgUser, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
		Product: "products/" + product.String(), DeviceName: "dev-x2", Department: "departments/" + deptB.String(),
	}})
	assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", reasonOfErr(err), "部门越出范围")
	child := e.create(t, orgUser, product, "dev-x3", func(d *devicev1.Device) {
		d.Department = "departments/" + deptA1.String()
	})
	_, err = e.devices.UpdateDevice(orgUser, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: child.GetDevice().GetName()}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"*"}},
	})
	assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", reasonOfErr(err), "部门类范围不能用 * 清空部门")
	selfDev := devices[4]
	moved, err := e.devices.UpdateDevice(self, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: selfDev.ref, Department: "departments/" + deptB.String()},
	})
	require.NoError(t, err)
	assert.Equal(t, "departments/"+deptB.String(), moved.GetDepartment())
	cleared, err := e.devices.UpdateDevice(self, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: selfDev.ref}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"*"}},
	})
	require.NoError(t, err, "本人范围用 * 清空部门")
	assert.Empty(t, cleared.GetDepartment())
}

// bolaWrites 返回对设备 ref 的全部写操作（BOLA 断言用）。更新同时改写标签，并在 dept 非零时尝试把设备移到调用方范围内的
// 部门 dept，断言越权写不能借改部门把设备移入自己的范围。
func bolaWrites(c devicev1.DeviceServiceClient, ref string, dept uuid.UUID) map[string]func(ctx context.Context) error {
	return map[string]func(ctx context.Context) error{
		"update": func(ctx context.Context) error {
			d := &devicev1.Device{Name: ref, DisplayName: "x", Tags: map[string]string{"bola": "x"}}
			paths := []string{"display_name", "tags"}
			if dept != uuid.Nil {
				d.Department = "departments/" + dept.String()
				paths = append(paths, "department")
			}
			_, err := c.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
				Device: d, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths},
			})
			return err
		},
		"disable": func(ctx context.Context) error {
			_, err := c.DisableDevice(ctx, &devicev1.DisableDeviceRequest{Name: ref})
			return err
		},
		"enable": func(ctx context.Context) error {
			_, err := c.EnableDevice(ctx, &devicev1.EnableDeviceRequest{Name: ref})
			return err
		},
		"reset": func(ctx context.Context) error {
			_, err := c.ResetDeviceSecret(ctx, &devicev1.ResetDeviceSecretRequest{Name: ref})
			return err
		},
		"reveal": func(ctx context.Context) error {
			_, err := c.RevealDeviceSecret(ctx, &devicev1.RevealDeviceSecretRequest{Name: ref})
			return err
		},
		"delete": func(ctx context.Context) error {
			_, err := c.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: ref})
			return err
		},
	}
}

// seedBulk 以超级用户为租户写入 n 台设备（慢查询与超时测试的数据量）。
func (e *devEnv) seedBulk(t *testing.T, tenant uuid.UUID, n int) {
	t.Helper()
	_, err := e.admin.Exec(t.Context(), `INSERT INTO device (id, tenant_id, product_id, product_key, name, tags,
secret_cipher, key_version, created_by, updated_by) SELECT gen_random_uuid(), $1, $2, 'a1B2c3D4e5F', 'bulk-' || g,
jsonb_build_object('k', g::text), '\x00', 1, 's', 's' FROM generate_series(1, $3::int) g`, tenant, idgen.New(), n)
	require.NoError(t, err)
	_, err = e.admin.Exec(t.Context(), `ANALYZE device`)
	require.NoError(t, err)
}

// background 是测试中持续施压的后台 goroutine 组：Stop 关闭停止信号并等待全部退出，已登记到 t.Cleanup，主 goroutine 的
// 断言失败（t.FailNow）时也会执行，不会把负载留给同一进程里后续的测试。
type background struct {
	stop chan struct{}
	once sync.Once
	wg   sync.WaitGroup
}

func startBackground(t *testing.T) *background {
	t.Helper()
	b := &background{stop: make(chan struct{})}
	t.Cleanup(b.Stop)
	return b
}

// Go 启动一个循环调用 fn 的 goroutine，直到 Stop；fn 每轮返回后检查停止信号。
func (b *background) Go(fn func()) {
	b.wg.Go(func() {
		for {
			select {
			case <-b.stop:
				return
			default:
			}
			fn()
		}
	})
}

// Stop 停止全部 goroutine 并等待退出（可重复调用）。
func (b *background) Stop() {
	b.once.Do(func() { close(b.stop) })
	b.wg.Wait()
}

// backoff 在被限流后按 metadata retry_after_ms 退避（限定在 5～100ms），Stop 时立即返回。
func (b *background) backoff(md map[string]string) {
	wait := 5 * time.Millisecond
	if ms, err := strconv.Atoi(md["retry_after_ms"]); err == nil {
		wait = min(max(time.Duration(ms)*time.Millisecond, wait), 100*time.Millisecond)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-b.stop:
	case <-timer.C:
	}
}

// slowFilter 是在租户内没有索引可用、需要扫描全部设备的条件（第 8.6 节登记的慢查询类型）。
const slowFilter = `display_name="zz*" AND NOT tags.k:*`

// slowWorkers 是每个租户每类慢查询的并发数。每租户每类只有 2 个名额，其余请求排队超过等待上限后被拒。
const slowWorkers = 64

// TestSlowQueryIsolation 覆盖第 13 节的慢查询隔离：两个租户各自持续以超出名额的并发发出慢查询（占满按租户的名额与查询池），
// 第三个租户的列表与计数照常成功（查询池满时按到达顺序等待，不被拒），业务池上的建设备与启停不受影响；超出名额的请求
// 返回 RATE_LIMITED 并计数。设备状态事件的处理（device-status）由 T3 交付，在 T3 中扩展本用例。
func TestSlowQueryIsolation(t *testing.T) {
	e := newDevEnv(t, func(c *conf.Config) { c.QueryDB.MaxConns = 4 })
	noisy := []uuid.UUID{idgen.New(), idgen.New()}
	for _, tenant := range noisy {
		e.seedBulk(t, tenant, 150000)
	}
	quiet := idgen.New()
	product := e.putProduct(quiet, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	quietCtx := e.user(t, quiet, "", principal.ScopeAll)
	dev := e.create(t, quietCtx, product, "dev-quiet").GetDevice()

	load := startBackground(t)
	var mu sync.Mutex
	codes := map[string]int{}
	for _, tenant := range noisy {
		ctx := e.user(t, tenant, "", principal.ScopeAll)
		for range slowWorkers {
			load.Go(func() {
				_, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{Filter: slowFilter})
				_, reason, md := errInfo(err)
				mu.Lock()
				codes[reason]++
				mu.Unlock()
				if reason == errorx.ReasonRateLimited {
					load.backoff(md)
				}
			})
		}
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return codes[errorx.ReasonRateLimited] > 0 && codes[""] > 0
	}, 60*time.Second, 50*time.Millisecond, "慢查询已占满名额")

	for i := range 5 {
		ctx, cancel := context.WithTimeout(quietCtx, 5*time.Second) // 北向截止时间
		list, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{Filter: `device_name="dev-*"`})
		require.NoError(t, err, "第三个租户的列表与计数成功")
		assert.Equal(t, int32(1), list.GetTotalSize())
		_, err = e.devices.CreateDevice(ctx, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
			Product: "products/" + product.String(), DeviceName: fmt.Sprintf("new-%04d", i),
		}})
		require.NoError(t, err, "业务池上的建设备不受慢查询影响")
		_, err = e.devices.DisableDevice(ctx, &devicev1.DisableDeviceRequest{Name: dev.GetName()})
		require.NoError(t, err)
		_, err = e.devices.EnableDevice(ctx, &devicev1.EnableDeviceRequest{Name: dev.GetName()})
		require.NoError(t, err)
		cancel()
	}
	load.Stop()
	_, body := e.adminGet(t, "/metrics")
	assert.NotContains(t, body, `iot_device_query_rejections_total{op="list"} 0`, "超出名额的请求被拒并计数")
	t.Logf("慢查询租户的结果分布：%v", codes)
}

// TestListStatementTimeout 覆盖查询池的语句超时：超过 query.statement_timeout 返回 TIMEOUT 并计入
// iot_device_query_timeouts_total{op="list"}；建设备使用业务池的语句超时，不受影响。
func TestListStatementTimeout(t *testing.T) {
	e := newDevEnv(t, func(c *conf.Config) { c.Query.StatementTimeout = time.Millisecond })
	tenant := idgen.New()
	e.seedBulk(t, tenant, 150000)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	_, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{Filter: slowFilter})
	code, reason, _ := errInfo(err)
	assert.Equal(t, errorx.CodeDeadlineExceeded, code)
	assert.Equal(t, errorx.ReasonTimeout, reason)
	_, body := e.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_device_query_timeouts_total{op="list"} 1`)
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	e.create(t, ctx, product, "dev-0001")
}

// TestRevocationLatencyUnderBatchCreate 测量批量创建打满限流时禁用设备的 access_revoked 发布延迟（第 10 节「总量」、第 13 节
// 一致性，T2 验收）：一个租户以 4 个并发持续批量创建（每批 500 台，受 ratelimit.batch 限流），另一租户每 300ms 禁用一台
// 设备，记录从禁用响应到 core 订阅收到 dom.device.device.access_revoked 的时间。只输出测量结果、不对墙钟断言（TEST-02），
// IOT_DEVICE_LATENCY=1 时运行，结果记入改动记录 0064。
func TestRevocationLatencyUnderBatchCreate(t *testing.T) {
	if os.Getenv("IOT_DEVICE_LATENCY") != "1" {
		t.Skip("设置 IOT_DEVICE_LATENCY=1 运行（约 30 秒，输出记入改动记录）")
	}
	e := newDevEnv(t)
	loadTenant, victimTenant := idgen.New(), idgen.New()
	loadProduct := e.putProduct(loadTenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	victimProduct := e.putProduct(victimTenant, "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_DIRECT)
	loadCtx := e.user(t, loadTenant, "", principal.ScopeAll)
	victimCtx := e.user(t, victimTenant, "", principal.ScopeAll)
	const samples = 40
	victims := make([]string, samples)
	for i := range victims {
		victims[i] = e.create(t, victimCtx, victimProduct, fmt.Sprintf("victim-%04d", i)).GetDevice().GetName()
	}

	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	var mu sync.Mutex
	received := map[string]time.Time{}
	_, err = nc.Subscribe("dom.device.device.access_revoked", func(m *nats.Msg) {
		var ev eventv1.DomainEvent
		if proto.Unmarshal(m.Data, &ev) == nil {
			mu.Lock()
			received["devices/"+ev.GetAggregateId()] = time.Now()
			mu.Unlock()
		}
	})
	require.NoError(t, err)
	require.NoError(t, nc.Flush())

	load := startBackground(t)
	var created, limited atomic.Int64
	var batchSeq atomic.Int64
	for range 4 {
		load.Go(func() {
			n := batchSeq.Add(1)
			reqs := make([]*devicev1.CreateDeviceRequest, 500)
			for i := range reqs {
				reqs[i] = &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
					Product: "products/" + loadProduct.String(), DeviceName: fmt.Sprintf("load-%06d-%03d", n, i),
				}}
			}
			_, err := e.devices.BatchCreateDevices(loadCtx, &devicev1.BatchCreateDevicesRequest{Requests: reqs})
			_, reason, md := errInfo(err)
			switch reason {
			case "":
				created.Add(500)
			case errorx.ReasonRateLimited:
				limited.Add(1)
				load.backoff(md)
			}
		})
	}
	sent := make(map[string]time.Time, samples)
	ticker := time.NewTicker(300 * time.Millisecond)
	for _, name := range victims {
		<-ticker.C
		_, err := e.devices.DisableDevice(victimCtx, &devicev1.DisableDeviceRequest{Name: name})
		require.NoError(t, err)
		sent[name] = time.Now()
	}
	ticker.Stop()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) >= samples
	}, 60*time.Second, 50*time.Millisecond, "全部 access_revoked 已发布")
	load.Stop()

	lat := make([]time.Duration, 0, len(sent))
	mu.Lock()
	for name, at := range sent {
		lat = append(lat, received[name].Sub(at))
	}
	mu.Unlock()
	slices.Sort(lat)
	var backlog int
	require.NoError(t, e.admin.QueryRow(t.Context(),
		`SELECT count(*) FROM mq_outbox WHERE published_at IS NULL AND tenant_id = $1`, loadTenant).Scan(&backlog))
	t.Logf("批量创建：%d 台成功、%d 次被限流；结束时普通记录积压 %d 条", created.Load(), limited.Load(), backlog)
	t.Logf("access_revoked 发布延迟（%d 个样本）：P50 %s，P99 %s，最大 %s", len(lat), lat[len(lat)/2],
		lat[len(lat)*99/100], lat[len(lat)-1])
}

// TestDeviceEpochInResponses 验证更新业务字段和凭证后，返回的连接状态仍带有保存的会话序号。
func TestDeviceEpochInResponses(t *testing.T) {
	e := newDevEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	d := e.create(t, ctx, product, "dev-epoch").GetDevice()
	require.Nil(t, d.GetConnectivity())
	const epoch = int64(1_798_121_234_567_890)
	_, err := e.admin.Exec(t.Context(), `INSERT INTO device_connectivity
(id, tenant_id, device_id, state, epoch, change_time, created_by, updated_by)
VALUES ($1, $2, $3, 'online', $4, now(), 's', 's')`, idgen.New(), tenant, deviceID(d), epoch)
	require.NoError(t, err)
	check := func(got *devicev1.Device, err error) {
		t.Helper()
		require.NoError(t, err)
		assert.Equal(t, epoch, got.GetConnectivity().GetEpoch())
	}
	name := d.GetName()
	check(e.devices.GetDevice(ctx, &devicev1.GetDeviceRequest{Name: name}))
	page, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{})
	require.NoError(t, err)
	require.Len(t, page.GetDevices(), 1)
	check(page.GetDevices()[0], nil)
	check(e.devices.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: name, DisplayName: "更新后"},
	}))
	check(e.devices.DisableDevice(ctx, &devicev1.DisableDeviceRequest{Name: name}))
	check(e.devices.EnableDevice(ctx, &devicev1.EnableDeviceRequest{Name: name}))
	reset, err := e.devices.ResetDeviceSecret(ctx, &devicev1.ResetDeviceSecretRequest{Name: name})
	check(reset.GetDevice(), err)
}

// TestOnlineDeviceCountBoundary 在重连压测所用的双产品条件下核对 total_size 的精确计数与截断标志。
func TestOnlineDeviceCountBoundary(t *testing.T) {
	e := newDevEnv(t)
	tenant := idgen.New()
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	for _, key := range []string{"a1B2c3D4e5F", "b2C3d4E5f6G"} {
		product := e.putProduct(tenant, key, productv1.NodeType_NODE_TYPE_DIRECT)
		e.create(t, ctx, product, "dev-never-online") // 初始化产品状态行，不应计入在线数
		_, err := e.admin.Exec(t.Context(), `WITH devices AS (
  INSERT INTO device (id, tenant_id, product_id, product_key, name, activate_time, secret_cipher, key_version,
    created_by, updated_by)
  SELECT gen_random_uuid(), $1, $2, $3, 'bulk-' || g, now(), '\x01', 1, 's', 's' FROM generate_series(1, 50000) g
  RETURNING id, tenant_id
)
INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch, change_time, created_by, updated_by)
SELECT gen_random_uuid(), tenant_id, id, 'online', 1, now(), 's', 's' FROM devices`, tenant, product, key)
		require.NoError(t, err)
	}
	_, err := e.admin.Exec(t.Context(), "ANALYZE device, device_connectivity")
	require.NoError(t, err)
	check := func(truncated bool) {
		t.Helper()
		list, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{
			Filter:   `state=STATE_ONLINE AND (product_key="a1B2c3D4e5F" OR product_key="b2C3d4E5f6G")`,
			PageSize: 1,
		})
		require.NoError(t, err)
		require.Len(t, list.GetDevices(), 1)
		assert.Equal(t, int32(100000), list.GetTotalSize())
		assert.Equal(t, truncated, list.GetTotalSizeTruncated())
	}
	check(false)
	_, err = e.admin.Exec(t.Context(), `WITH activated AS (
  UPDATE device SET activate_time = now()
  WHERE tenant_id = $1 AND product_key = 'a1B2c3D4e5F' AND name = 'dev-never-online'
  RETURNING id, tenant_id
)
INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch, change_time, created_by, updated_by)
SELECT gen_random_uuid(), tenant_id, id, 'online', 1, now(), 's', 's' FROM activated`, tenant)
	require.NoError(t, err)
	check(true)
}
