package service

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// directTx 直接执行 fn（事务语义由 data 集成测试验证）。
type directTx struct{}

func (directTx) InTx(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

func (directTx) InReadOnly(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

func (directTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

// passScope 原样返回过滤条件（不涉及「本部门及下级」的用例）。
type passScope struct{}

func (passScope) Resolve(_ context.Context, f authz.ScopeFilter) (authz.ScopeFilter, error) {
	f.IncludeSubOrgs = false
	return f, nil
}

// noLimit 总是放行。
type noLimit struct{}

func (noLimit) AllowN(context.Context, uuid.UUID, int) error { return nil }

func (noLimit) Acquire(context.Context, uuid.UUID, biz.QueryOp) (func(), error) {
	return func() {}, nil
}

// nopMetrics 丢弃指标。
type nopMetrics struct{}

func (nopMetrics) DevicesCreated(string, int)   {}
func (nopMetrics) DevicesDeleted(string, int)   {}
func (nopMetrics) SecretOperations(string, int) {}
func (nopMetrics) FilterRejected(string)        {}
func (nopMetrics) QueryTimedOut(string)         {}

type seqIDs struct{ n int }

func (s *seqIDs) New() uuid.UUID {
	s.n++
	return uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", s.n))
}

// deviceSvcEnv 是 DeviceService 的测试环境：真实用例 + mock 仓储。
type deviceSvcEnv struct {
	devices  *mock.MockDeviceRepo
	queries  *mock.MockDeviceQueryRepo
	auditor  *mock.MockAuditor
	classes  *mock.MockTopicClasses
	injector *mock.MockUplinkInjector
	svc      *DeviceService
}

func newDeviceSvcEnv(t *testing.T) *deviceSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &deviceSvcEnv{
		devices: mock.NewMockDeviceRepo(ctrl), queries: mock.NewMockDeviceQueryRepo(ctrl),
		auditor: mock.NewMockAuditor(ctrl), classes: mock.NewMockTopicClasses(ctrl),
		injector: mock.NewMockUplinkInjector(ctrl),
	}
	refs := mock.NewMockFilterRefRepo(ctrl)
	refs.EXPECT().ProductIDs(gomock.Any(), gomock.Any(), gomock.Any()).Return(map[string]uuid.UUID{}, nil).AnyTimes()
	uc := biz.NewDeviceUsecase(biz.DeviceDeps{
		Journal: &scopeRecorder{},
		Tx:      directTx{}, QueryTx: directTx{}, Events: mock.NewMockEventPublisher(ctrl), Auditor: e.auditor,
		Clock: clock.NewFake(convNow), IDs: &seqIDs{}, Devices: e.devices, Queries: e.queries, FilterRefs: refs,
		ProductStates: mock.NewMockProductStateRepo(ctrl), Usage: mock.NewMockUsageRepo(ctrl),
		Products: mock.NewMockProductCatalog(ctrl), Scope: passScope{}, Secrets: mock.NewMockDeviceSecrets(ctrl),
		BatchLimiter: noLimit{}, SecretLimiter: noLimit{}, QueryLimiter: noLimit{}, Metrics: nopMetrics{},
		Quota: biz.DeviceQuota{DevicesPerTenant: 10},
	})
	pager, err := pagination.NewPager(strings.Repeat("k", 32), "")
	require.NoError(t, err)
	debug := biz.NewDebugUsecase(biz.DebugDeps{
		Devices: uc, Products: e.classes, Injector: e.injector, Limiter: noLimit{}, Tx: directTx{},
		Auditor: e.auditor, Clock: clock.Real(), IDs: &seqIDs{},
	})
	e.svc = NewDeviceService(uc, debug, pager)
	return e
}

func svcCtx(scope principal.DataScope) context.Context {
	return principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: "0193a1b2-0000-7000-8000-000000000101", TenantID: convTenant.String(),
		DataScope: scope,
	})
}

func svcDevice(i int) *biz.Device {
	id := uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-0000000001%02d", i))
	return &biz.Device{
		ID: id, TenantID: convTenant, ProductID: convOrg, ProductKey: "a1B2c3D4e5F", Name: fmt.Sprintf("dev-%04d", i),
		Enabled: true, Revision: 1, CreatedAt: convNow.Add(-1e9 * 1), CreatedBy: "user:x",
	}
}

// TestListDevicesPaging 覆盖键集令牌：多取一条判断下一页，令牌带上一页最后一行的游标；条件（按规范形式）与排序变化后
// 旧令牌失效；DSL 错误映射为 field.filter。
func TestListDevicesPaging(t *testing.T) {
	t.Parallel()
	e := newDeviceSvcEnv(t)
	ctx := svcCtx(principal.ScopeAll)
	var queries []biz.DeviceQuery
	e.queries.EXPECT().ListDevices(gomock.Any(), convTenant, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, q biz.DeviceQuery) ([]*biz.Device, error) {
			queries = append(queries, q)
			return []*biz.Device{svcDevice(1), svcDevice(2), svcDevice(3)}[:min(3, int(q.Limit))], nil
		}).Times(2)
	e.queries.EXPECT().CountDevices(gomock.Any(), convTenant, gomock.Any(), gomock.Any(), biz.MaxCountedDevices).
		Return(int64(3), nil).Times(2)

	page1, err := e.svc.ListDevices(ctx, &devicev1.ListDevicesRequest{PageSize: 2, Filter: `tags.a:*`})
	require.NoError(t, err)
	assert.Len(t, page1.GetDevices(), 2)
	assert.NotEmpty(t, page1.GetNextPageToken())
	assert.Equal(t, int32(3), page1.GetTotalSize())
	assert.Equal(t, int32(3), queries[0].Limit, "多取一条")
	assert.Nil(t, queries[0].After)

	_, err = e.svc.ListDevices(ctx, &devicev1.ListDevicesRequest{
		PageSize: 2, Filter: `tags.a : *`, PageToken: page1.GetNextPageToken(), Skip: 1,
	})
	require.NoError(t, err, "同义写法的规范形式相同，令牌通用")
	require.NotNil(t, queries[1].After)
	assert.Equal(t, svcDevice(2).ID, queries[1].After.ID, "游标为上一页最后一行")
	assert.Equal(t, int64(1), queries[1].Offset, "skip 为游标之后的偏移")

	for _, req := range []*devicev1.ListDevicesRequest{
		{PageSize: 2, Filter: `tags.b:*`, PageToken: page1.GetNextPageToken()},
		{PageSize: 2, Filter: `tags.a:*`, OrderBy: "create_time", PageToken: page1.GetNextPageToken()},
	} {
		_, err := e.svc.ListDevices(ctx, req)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), "条件或排序变化后旧令牌失效")
	}
	_, err = e.svc.ListDevices(ctx, &devicev1.ListDevicesRequest{Filter: `state=STATE_X`})
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, "value_invalid at 6", xe.Metadata()["field.filter"])
}

// TestUpdateDeviceStarClears 覆盖第 9.3 节的两条 service 单测：* 掩码清空未提供的字段；本人范围的调用方用 * 清空部门成功。
func TestUpdateDeviceStarClears(t *testing.T) {
	t.Parallel()
	e := newDeviceSvcEnv(t)
	cur := svcDevice(1)
	cur.CreatedBy = "user:0193a1b2-0000-7000-8000-000000000101"
	cur.DisplayName, cur.Tags, cur.OrgID = "旧", map[string]string{"a": "1"}, convOrg
	e.devices.EXPECT().GetDevice(gomock.Any(), convTenant, cur.ID, biz.LockUpdate).Return(cur, nil)
	var written *biz.Device
	e.devices.EXPECT().UpdateSettings(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, d *biz.Device) (*biz.Device, error) {
			written = d
			return d, nil
		})
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	got, err := e.svc.UpdateDevice(svcCtx(principal.ScopeSelf), &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: DeviceName(cur.ID), DisplayName: "新"}, UpdateMask: &fieldmaskpb.FieldMask{
			Paths: []string{"*"},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "新", written.DisplayName)
	assert.Nil(t, written.Tags, "未提供的标签被清空")
	assert.Equal(t, uuid.Nil, written.OrgID, "本人范围用 * 清空部门成功")
	assert.Empty(t, got.GetDepartment())

	_, err = e.svc.UpdateDevice(svcCtx(principal.ScopeOrg), &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: DeviceName(cur.ID)}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"*"}},
	})
	assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", errorx.ReasonOf(err), "部门类范围用 * 清空部门被拒")
}

func TestDeviceServiceRequestErrors(t *testing.T) {
	t.Parallel()
	e := newDeviceSvcEnv(t)
	ctx := svcCtx(principal.ScopeAll)
	_, err := e.svc.BatchCreateDevices(ctx, &devicev1.BatchCreateDevicesRequest{Requests: []*devicev1.CreateDeviceRequest{
		{Device: &devicev1.Device{DeviceName: "dev-0001"}, RequestId: uuid.NewString()},
	}})
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, "must_be_empty", xe.Metadata()["field.requests[0].request_id"])
	_, err = e.svc.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: DeviceName(convID)}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"product"}},
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), "掩码白名单")
	_, err = e.svc.UpdateDevice(ctx, &devicev1.UpdateDeviceRequest{
		Device: &devicev1.Device{Name: DeviceName(convID), Etag: "x"},
	})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err), "无法解析的 etag")
	_, err = e.svc.BatchRevealDeviceSecrets(ctx, &devicev1.BatchRevealDeviceSecretsRequest{Names: []string{"devices/x"}})
	assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err))
	_, err = e.svc.GetDevice(context.Background(), &devicev1.GetDeviceRequest{Name: DeviceName(convID)})
	assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err), "缺少主体")
	_, err = e.svc.ListDevices(context.Background(), &devicev1.ListDevicesRequest{})
	assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))
}

// TestDebugDeviceSpan 只用 mid 关联处理结果，校验失败、成功和发布失败均不记录原始报文。
func TestDebugDeviceSpan(t *testing.T) {
	e := newDeviceSvcEnv(t)
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { assert.NoError(t, tp.Shutdown(context.Background())) })
	ctx := svcCtx(principal.ScopeAll)
	dev := svcDevice(1)
	req := &devicev1.DebugDeviceRequest{
		Name: "devices/wrong", Topic: "/sys/a1B2c3D4e5F/dev-0001/thing/property/post", Payload: []byte("sensitive-body"),
	}
	_, err := e.svc.DebugDevice(ctx, req)
	require.Error(t, err)
	req.Name = DeviceName(dev.ID)
	ids := &seqIDs{}
	for _, fail := range []bool{false, true} {
		mid := ids.New()
		e.devices.EXPECT().GetDevice(gomock.Any(), convTenant, dev.ID, biz.LockNone).Return(dev, nil)
		e.classes.EXPECT().Classes(gomock.Any(), dev).Return(nil, nil)
		e.injector.EXPECT().Prepare(dev, mid, req.GetTopic(), req.GetPayload()).Return(
			biz.PublishUplink(func(context.Context) error {
				if fail {
					return biz.ErrTimeout.WithMetadata("mid", mid.String())
				}
				return nil
			}), nil)
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
		if fail {
			e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
		}
		spanCtx, span := tp.Tracer("test").Start(ctx, "device.DebugDevice")
		resp, err := e.svc.DebugDevice(spanCtx, req)
		span.End()
		if fail {
			require.ErrorIs(t, err, biz.ErrTimeout)
			assert.Nil(t, resp)
		} else {
			require.NoError(t, err)
			assert.Equal(t, mid.String(), resp.GetMid())
		}
		ended := rec.Ended()
		got := ended[len(ended)-1]
		require.Len(t, got.Attributes(), 1)
		assert.Equal(t, "iot.mid", string(got.Attributes()[0].Key))
		assert.Equal(t, mid.String(), got.Attributes()[0].Value.AsString())
		assert.Empty(t, got.Events())
	}
}
