package biz_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var (
	testNow    = time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)
	testTenant = uuid.MustParse("0193a1b2-7a4b-7c3d-8e5f-0123456789ab")
)

// directTx 是直接执行 fn 的 Transactor（事务语义由 data 集成测试验证）；calls 记录每次事务的租户与类型。
type directTx struct{ calls *[]string }

func (t directTx) record(kind string, tenantID uuid.UUID) {
	if t.calls != nil {
		*t.calls = append(*t.calls, kind+":"+tenantID.String())
	}
}

func (t directTx) InTx(ctx context.Context, tenantID uuid.UUID, fn func(context.Context) error) error {
	t.record("tx", tenantID)
	return fn(ctx)
}

func (t directTx) InSnapshot(ctx context.Context, tenantID uuid.UUID, fn func(context.Context) error) error {
	t.record("snapshot", tenantID)
	return fn(ctx)
}

// seqIDs 按顺序返回固定 ID。
type seqIDs struct{ n int }

func (s *seqIDs) New() uuid.UUID {
	s.n++
	return uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", s.n))
}

// userCtx 返回租户 tenantID 中用户主体的 context。
func userCtx(tenantID uuid.UUID) context.Context {
	return principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: tenantID.String(),
	})
}

// productEnv 是产品用例的测试环境：真实用例 + mock 仓储与端口。
type productEnv struct {
	products   *mock.MockProductRepo
	routes     *mock.MockRouteRepo
	init       *mock.MockProductInitRepo
	usage      *mock.MockUsageRepo
	categories *mock.MockCategoryRepo
	secrets    *mock.MockProductSecrets
	devices    *mock.MockDeviceCounter
	metrics    *mock.MockProductMetrics
	events     *mock.MockEventPublisher
	auditor    *mock.MockAuditor
	txCalls    []string
	quota      biz.Quota
	uc         *biz.ProductUsecase
	ctx        context.Context
}

func newProductEnv(t *testing.T) *productEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &productEnv{
		products: mock.NewMockProductRepo(ctrl), routes: mock.NewMockRouteRepo(ctrl),
		init: mock.NewMockProductInitRepo(ctrl), usage: mock.NewMockUsageRepo(ctrl),
		categories: mock.NewMockCategoryRepo(ctrl), secrets: mock.NewMockProductSecrets(ctrl),
		devices: mock.NewMockDeviceCounter(ctrl), metrics: mock.NewMockProductMetrics(ctrl),
		events: mock.NewMockEventPublisher(ctrl), auditor: mock.NewMockAuditor(ctrl),
		quota: biz.Quota{ProductsPerTenant: 10, TSLBytesPerTenant: 1 << 20}, ctx: userCtx(testTenant),
	}
	e.uc = biz.NewProductUsecase(biz.ProductDeps{
		Tx: directTx{calls: &e.txCalls}, Events: e.events, Auditor: e.auditor, Clock: clock.NewFake(testNow),
		IDs: &seqIDs{}, Products: e.products, Routes: e.routes, Init: e.init, Usage: e.usage,
		Categories: e.categories, Secrets: e.secrets, Devices: e.devices, Metrics: e.metrics, Quota: e.quota,
	})
	return e
}

// storedProduct 返回已存储（已补齐默认值）的开发中产品。
func storedProduct(id uuid.UUID) *biz.Product {
	s := unsetSettings("温控器")
	s.Access, s.Runtime = s.Access.WithDefaults(), s.Runtime.WithDefaults()
	return &biz.Product{
		ID: id, TenantID: testTenant, ProductKey: "a1B2c3D4e5F", ProductSettings: s,
		NodeType: biz.NodeDirect, DataFormat: biz.DataFormatAlinkJSON, State: biz.ProductDeveloping, Revision: 3,
		CreatedAt: testNow, UpdatedAt: testNow,
	}
}

// unsetSettings 返回请求中没有提供任何配置时的取值。
func unsetSettings(name string) biz.ProductSettings {
	return biz.ProductSettings{
		DisplayName: name,
		Access:      biz.AccessConfig{TokenTTL: biz.DurationUnset, PasswordMaxTTL: biz.DurationUnset},
		Runtime: biz.RuntimeConfig{
			HeartbeatInterval: biz.DurationUnset, OfflineDebounce: biz.DurationUnset,
			LateThreshold: biz.DurationUnset,
		},
	}
}
