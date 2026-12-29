package service

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// productDeletedEvent 返回合法的产品删除事件（aggregate 为产品 convOrg）。
func productDeletedEvent(t *testing.T, productKey string) *eventv1.DomainEvent {
	t.Helper()
	payload, err := anypb.New(&productv1.ProductDeletedPayload{
		ProductKey: productKey, DeleteTime: timestamppb.New(statusTime),
	})
	require.NoError(t, err)
	return &eventv1.DomainEvent{
		Id: "e-1", Type: "product.product.deleted", Source: "product", TenantId: convTenant.String(),
		AggregateType: "product", AggregateId: convOrg.String(), AggregateVersion: 3, Payload: payload,
	}
}

type pdConsumerEnv struct {
	products *mock.MockDeletedProductVerifier
	tombs    *mock.MockProductTombstoneRepo
	window   *mock.MockProductDevicesRepo
	metrics  *resultCounts
	logs     *bytes.Buffer
	c        *ProductDeletedConsumer
}

func newPDConsumer(t *testing.T) *pdConsumerEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &pdConsumerEnv{
		products: mock.NewMockDeletedProductVerifier(ctrl), tombs: mock.NewMockProductTombstoneRepo(ctrl),
		window: mock.NewMockProductDevicesRepo(ctrl), metrics: &resultCounts{counts: map[string]int{}},
		logs: &bytes.Buffer{},
	}
	uc := biz.NewProductDeletedUsecase(biz.ProductDeletedDeps{
		Journal: &scopeRecorder{},
		Tx:      directTx{}, Products: e.products, Tombstones: e.tombs, Devices: e.window,
		DeviceRepo: mock.NewMockDeviceRepo(ctrl), Usage: mock.NewMockUsageRepo(ctrl),
		Events: mock.NewMockEventPublisher(ctrl), Auditor: mock.NewMockAuditor(ctrl),
		Clock: clock.NewFake(statusTime.Add(time.Minute)), Metrics: e.metrics, DeviceMetrics: nopDeviceMetrics{},
	})
	e.c = NewProductDeletedConsumer(uc, slog.New(slog.NewJSONHandler(e.logs, nil)))
	return e
}

// nopDeviceMetrics 是不记录的设备指标。
type nopDeviceMetrics struct{}

func (nopDeviceMetrics) DevicesCreated(string, int)   {}
func (nopDeviceMetrics) DevicesDeleted(string, int)   {}
func (nopDeviceMetrics) SecretOperations(string, int) {}
func (nopDeviceMetrics) FilterRejected(string)        {}
func (nopDeviceMetrics) QueryTimedOut(string)         {}

func (e *pdConsumerEnv) handle(t *testing.T, ceType string, tenant uuid.UUID, ev *eventv1.DomainEvent) error {
	t.Helper()
	return e.c.Handle(context.Background(), delivery(t, ProductDeletedSubject, ceType, tenant, ev))
}

// gone 让核实返回产品不存在、productKey 不属于存活的产品。
func (e *pdConsumerEnv) gone() {
	e.products.EXPECT().VerifyProduct(gomock.Any(), convTenant, convOrg).Return(biz.Product{}, biz.ErrProductNotInCatalog)
	e.products.EXPECT().VerifyProductKey(gomock.Any(), "a1B2c3D4e5F").Return(biz.Product{}, biz.ErrProductNotInCatalog)
}

// TestProductDeletedConsumerCleans 覆盖正常路径：核实产品不存在后以 ce-time 写墓碑（system:device 主体），保留设备记 WARN 日志。
func TestProductDeletedConsumerCleans(t *testing.T) {
	e := newPDConsumer(t)
	e.gone()
	e.tombs.EXPECT().Tombstone(gomock.Any(), convTenant, convOrg, "a1B2c3D4e5F", statusTime).DoAndReturn(
		func(ctx context.Context, _, _ uuid.UUID, _ string, at time.Time) (time.Time, error) {
			assert.Equal(t, "system:device", biz.CreatedBy(ctx))
			return at, nil
		})
	e.window.EXPECT().LockWindowDevices(gomock.Any(), convTenant, convOrg, gomock.Any(), 500).Return(nil, nil)
	e.window.EXPECT().HasWindowDevices(gomock.Any(), convTenant, convOrg, gomock.Any()).Return(false, nil)
	e.window.EXPECT().CountRetainedDevices(gomock.Any(), convTenant, convOrg, gomock.Any()).Return(int64(2), nil)
	require.NoError(t, e.handle(t, ProductDeletedType, convTenant, productDeletedEvent(t, "a1B2c3D4e5F")))
	assert.Equal(t, map[string]int{biz.ProductDeletionCleaned: 1}, e.metrics.counts)
	assert.Contains(t, e.logs.String(), `"level":"WARN"`)
	assert.Contains(t, e.logs.String(), `"retained":2`)
	assert.Contains(t, e.logs.String(), convOrg.String())
}

func TestProductDeletedConsumerNoRetainedNoLog(t *testing.T) {
	e := newPDConsumer(t)
	e.gone()
	e.tombs.EXPECT().Tombstone(gomock.Any(), convTenant, convOrg, "a1B2c3D4e5F", statusTime).Return(statusTime, nil)
	e.window.EXPECT().LockWindowDevices(gomock.Any(), convTenant, convOrg, gomock.Any(), 500).Return(nil, nil)
	e.window.EXPECT().HasWindowDevices(gomock.Any(), convTenant, convOrg, gomock.Any()).Return(false, nil)
	e.window.EXPECT().CountRetainedDevices(gomock.Any(), convTenant, convOrg, gomock.Any()).Return(int64(0), nil)
	require.NoError(t, e.handle(t, ProductDeletedType, convTenant, productDeletedEvent(t, "a1B2c3D4e5F")))
	assert.Empty(t, e.logs.String())
}

func TestProductDeletedConsumerSkipsUnknownType(t *testing.T) {
	e := newPDConsumer(t)
	err := e.handle(t, "iot.product.product.deleted.v2", convTenant, productDeletedEvent(t, "a1B2c3D4e5F"))
	require.ErrorIs(t, err, mq.ErrSkip)
}

// TestProductDeletedConsumerPermanent 覆盖永久错误：格式非法、租户不一致与核实时产品仍存在（伪造的删除事件）都进 DLQ。
func TestProductDeletedConsumerPermanent(t *testing.T) {
	other := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ff")
	tests := []struct {
		name   string
		tenant uuid.UUID
		noTime bool
		mutate func(ev *eventv1.DomainEvent)
		verify bool
	}{
		{name: "missing_ce_tenant", tenant: uuid.Nil},
		{name: "missing_ce_time", tenant: convTenant, noTime: true},
		{name: "body_tenant_mismatch", tenant: convTenant, mutate: func(ev *eventv1.DomainEvent) {
			ev.TenantId = other.String()
		}},
		{name: "wrong_aggregate_type", tenant: convTenant, mutate: func(ev *eventv1.DomainEvent) {
			ev.AggregateType = "device"
		}},
		{name: "bad_aggregate_id", tenant: convTenant, mutate: func(ev *eventv1.DomainEvent) { ev.AggregateId = "x" }},
		{name: "wrong_payload_type", tenant: convTenant, mutate: func(ev *eventv1.DomainEvent) {
			ev.Payload, _ = anypb.New(&productv1.ProductChangedPayload{})
		}},
		{name: "bad_product_key", tenant: convTenant, mutate: func(ev *eventv1.DomainEvent) {
			ev.Payload, _ = anypb.New(&productv1.ProductDeletedPayload{ProductKey: "x"})
		}},
		{name: "product_still_exists", tenant: convTenant, verify: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newPDConsumer(t)
			ev := productDeletedEvent(t, "a1B2c3D4e5F")
			if tt.mutate != nil {
				tt.mutate(ev)
			}
			if tt.verify {
				e.products.EXPECT().VerifyProduct(gomock.Any(), convTenant, convOrg).Return(biz.Product{ID: convOrg}, nil)
			}
			d := delivery(t, ProductDeletedSubject, ProductDeletedType, tt.tenant, ev)
			if tt.noTime {
				d.Header.Del(mq.HeaderTime)
			}
			err := e.c.Handle(context.Background(), d)
			require.True(t, mq.IsPermanent(err), "%v", err)
			if tt.verify {
				require.ErrorIs(t, err, biz.ErrProductStillExists)
				assert.Equal(t, map[string]int{biz.ProductDeletionUnverified: 1}, e.metrics.counts)
				return
			}
			require.ErrorIs(t, err, biz.ErrProductDeletionInvalid)
			assert.Empty(t, e.metrics.counts)
		})
	}
}

func TestProductDeletedConsumerRetry(t *testing.T) {
	e := newPDConsumer(t)
	unavailable := errorx.Unavailable(errorx.ReasonUnavailable, "product 不可用")
	e.products.EXPECT().VerifyProduct(gomock.Any(), convTenant, convOrg).Return(biz.Product{}, unavailable)
	err := e.handle(t, ProductDeletedType, convTenant, productDeletedEvent(t, "a1B2c3D4e5F"))
	require.ErrorIs(t, err, unavailable)
	assert.False(t, mq.IsPermanent(err))
	assert.Equal(t, map[string]int{biz.ProductDeletionRetry: 1}, e.metrics.counts)
}
