package biz_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

func TestClampProductDeleteTime(t *testing.T) {
	floor := testNow.Add(-biz.ProductDeleteMaxAge)
	tests := []struct {
		name   string
		ceTime time.Time
		want   time.Time
	}{
		{"within", testNow.Add(-time.Hour), testNow.Add(-time.Hour)},
		{"at_now", testNow, testNow},
		{"at_floor", floor, floor},
		{"older_than_24h", testNow.Add(-25 * time.Hour), floor},
		{"forged_epoch", time.Unix(0, 0), floor},
		{"future", testNow.Add(time.Minute), testNow},
		{"non_utc_zone", testNow.Add(-time.Hour).In(time.FixedZone("CST", 8*3600)), testNow.Add(-time.Hour)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := biz.ClampProductDeleteTime(tt.ceTime, testNow)
			assert.True(t, tt.want.Equal(got), "got %s want %s", got, tt.want)
			assert.Equal(t, time.UTC, got.Location())
		})
	}
}

// pdEnv 是产品删除处理用例的测试环境。
type pdEnv struct {
	products   *mock.MockDeletedProductVerifier
	tombstones *mock.MockProductTombstoneRepo
	window     *mock.MockProductDevicesRepo
	devices    *mock.MockDeviceRepo
	usage      *mock.MockUsageRepo
	events     *mock.MockEventPublisher
	auditor    *mock.MockAuditor
	metrics    *countMetrics
	devMetrics *fakeMetrics
	txCalls    []string
	uc         *biz.ProductDeletedUsecase
}

func newPDEnv(t *testing.T) *pdEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &pdEnv{
		products: mock.NewMockDeletedProductVerifier(ctrl), tombstones: mock.NewMockProductTombstoneRepo(ctrl),
		window: mock.NewMockProductDevicesRepo(ctrl), devices: mock.NewMockDeviceRepo(ctrl),
		usage: mock.NewMockUsageRepo(ctrl), events: mock.NewMockEventPublisher(ctrl),
		auditor: mock.NewMockAuditor(ctrl), metrics: newCountMetrics(),
		devMetrics: &fakeMetrics{counts: map[string]int{}},
	}
	e.uc = biz.NewProductDeletedUsecase(biz.ProductDeletedDeps{
		Journal: &scopeRecorder{},
		Tx:      directTx{mu: &sync.Mutex{}, calls: &e.txCalls}, Products: e.products, Tombstones: e.tombstones,
		Devices: e.window, DeviceRepo: e.devices, Usage: e.usage, Events: e.events, Auditor: e.auditor,
		Clock: clock.NewFake(testNow), Metrics: e.metrics, DeviceMetrics: e.devMetrics,
	})
	return e
}

func deletion() biz.ProductDeletion {
	return biz.ProductDeletion{
		TenantID: testTenant, ProductID: testProduct, ProductKey: "a1B2c3D4e5F", DeleteTime: testNow.Add(-time.Minute),
	}
}

// productGone 让核实返回「产品不存在」且 productKey 不属于存活的产品。
func (e *pdEnv) productGone() {
	e.products.EXPECT().VerifyProduct(gomock.Any(), testTenant, testProduct).Return(biz.Product{},
		biz.ErrProductNotInCatalog)
	e.products.EXPECT().VerifyProductKey(gomock.Any(), "a1B2c3D4e5F").Return(biz.Product{},
		biz.ErrProductNotInCatalog)
}

// groupsLocked 让整批分组加锁成功（次数不限）。
func (e *pdEnv) groupsLocked() {
	e.window.EXPECT().LockDeviceGroups(gomock.Any(), testTenant, gomock.Any()).AnyTimes().Return(nil)
}

// deviceIDs 返回设备 ID（保持顺序）。
func deviceIDs(devices []*biz.Device) []uuid.UUID {
	out := make([]uuid.UUID, 0, len(devices))
	for _, d := range devices {
		out = append(out, d.ID)
	}
	return out
}

// windowDevices 返回 n 台窗口内的设备。
func windowDevices(offset, n int) []*biz.Device {
	out := make([]*biz.Device, n)
	for i := range out {
		out[i] = device(uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", offset+i+1)), uuid.Nil, testUser)
	}
	return out
}

// expectSoftDeletes 让软删除、事件与审计全部成功，记录发布的事件与审计。
func (e *pdEnv) expectSoftDeletes(events *[]biz.Event, audits *[]biz.AuditEntry) {
	e.devices.EXPECT().SoftDeleteDevice(gomock.Any(), testTenant, gomock.Any()).AnyTimes().DoAndReturn(
		func(_ context.Context, _, id uuid.UUID) (*biz.Device, error) {
			d := device(id, uuid.Nil, testUser)
			d.Revision, d.UpdatedAt = 4, testNow
			return d, nil
		})
	e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(_ context.Context, evs ...biz.Event) error {
			*events = append(*events, evs...)
			return nil
		})
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(_ context.Context, entries ...biz.AuditEntry) error {
			*audits = append(*audits, entries...)
			return nil
		})
}

func TestProductDeletedInvalid(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(ev *biz.ProductDeletion)
	}{
		{"no_tenant", func(ev *biz.ProductDeletion) { ev.TenantID = uuid.Nil }},
		{"no_product", func(ev *biz.ProductDeletion) { ev.ProductID = uuid.Nil }},
		{"bad_product_key", func(ev *biz.ProductDeletion) { ev.ProductKey = "bad key" }},
		{"no_ce_time", func(ev *biz.ProductDeletion) { ev.DeleteTime = time.Time{} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newPDEnv(t)
			ev := deletion()
			tt.mutate(&ev)
			_, err := e.uc.Handle(context.Background(), ev)
			require.ErrorIs(t, err, biz.ErrProductDeletionInvalid)
			assert.Empty(t, e.metrics.counts)
			assert.Empty(t, e.txCalls, "非法事件不核实、不写库")
		})
	}
}

// TestProductDeletedVerify 覆盖核实的非清理分支：产品仍存在、或载荷的 productKey 仍属于另一个存活的产品（不写墓碑，永久
// 错误，计为 unverified）；按 ID 或按 productKey 核实时 product 不可用（暂时性错误，计为 retry）。
func TestProductDeletedVerify(t *testing.T) {
	unavailable := errorx.Unavailable(errorx.ReasonUnavailable, "product 不可用")
	gone := func(e *pdEnv) {
		e.products.EXPECT().VerifyProduct(gomock.Any(), testTenant, testProduct).Return(biz.Product{},
			biz.ErrProductNotInCatalog)
	}
	owner := product(biz.NodeTypeDirect)
	owner.ID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ff")
	tests := []struct {
		name       string
		expect     func(e *pdEnv)
		err        error
		wantResult string
		permanent  bool
	}{
		{"product_still_exists", func(e *pdEnv) {
			e.products.EXPECT().VerifyProduct(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeDirect), nil)
		}, nil, biz.ProductDeletionUnverified, true},
		{"product_unavailable", func(e *pdEnv) {
			e.products.EXPECT().VerifyProduct(gomock.Any(), testTenant, testProduct).Return(biz.Product{}, unavailable)
		}, unavailable, biz.ProductDeletionRetry, false},
		// 伪造：随机产品 ID 配上在用产品的 productKey（该产品尚无状态行时会被抢先建墓碑行）
		{"product_key_still_owned", func(e *pdEnv) {
			gone(e)
			e.products.EXPECT().VerifyProductKey(gomock.Any(), "a1B2c3D4e5F").Return(owner, nil)
		}, nil, biz.ProductDeletionUnverified, true},
		{"product_key_unavailable", func(e *pdEnv) {
			gone(e)
			e.products.EXPECT().VerifyProductKey(gomock.Any(), "a1B2c3D4e5F").Return(biz.Product{}, unavailable)
		}, unavailable, biz.ProductDeletionRetry, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newPDEnv(t)
			tt.expect(e)
			_, err := e.uc.Handle(context.Background(), deletion())
			require.Error(t, err)
			assert.Equal(t, tt.permanent, errors.Is(err, biz.ErrProductStillExists))
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			}
			assert.Equal(t, map[string]int{tt.wantResult: 1}, e.metrics.counts)
			assert.Empty(t, e.txCalls, "未核实不写墓碑")
		})
	}
}

// TestProductDeletedCleansInBatches 覆盖清理分支：删除时间限定后写墓碑，窗口为「生效的删除时间减 5 分钟」，每批最多
// 500 台；不足 500 台或空批复核仍有余项时继续；逐台发布三种事件
// （CAUSE_PRODUCT_DELETED，操作者 system:device）与审计，每批最后扣减用量；随后统计保留设备并计数。
func TestProductDeletedCleansInBatches(t *testing.T) {
	e := newPDEnv(t)
	e.productGone()
	stored := testNow.Add(-2 * time.Hour) // 重投时墓碑保存的是第一次处理的删除时间
	ev := deletion()
	ev.DeleteTime = testNow.Add(-48 * time.Hour)
	floor := testNow.Add(-biz.ProductDeleteMaxAge)
	first, second, third := windowDevices(0, 500), windowDevices(500, 2), windowDevices(502, 1)
	gomock.InOrder(
		e.tombstones.EXPECT().Tombstone(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F", floor).Return(stored, nil),
		e.window.EXPECT().LockWindowDevices(gomock.Any(), testTenant, testProduct, stored.Add(-biz.ProductDeleteWindow),
			500).Return(first, nil),
		e.window.EXPECT().LockDeviceGroups(gomock.Any(), testTenant, deviceIDs(first)).Return(nil),
		e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 500).Return(nil),
		e.tombstones.EXPECT().Tombstone(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F", floor).Return(stored, nil),
		e.window.EXPECT().LockWindowDevices(gomock.Any(), testTenant, testProduct, stored.Add(-biz.ProductDeleteWindow),
			500).Return(second, nil),
		e.window.EXPECT().LockDeviceGroups(gomock.Any(), testTenant, deviceIDs(second)).Return(nil),
		e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 2).Return(nil),
		e.tombstones.EXPECT().Tombstone(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F", floor).Return(stored, nil),
		e.window.EXPECT().LockWindowDevices(gomock.Any(), testTenant, testProduct, stored.Add(-biz.ProductDeleteWindow),
			500).Return(nil, nil),
		e.window.EXPECT().HasWindowDevices(gomock.Any(), testTenant, testProduct, stored.Add(-biz.ProductDeleteWindow)).
			Return(true, nil),
		e.tombstones.EXPECT().Tombstone(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F", floor).Return(stored, nil),
		e.window.EXPECT().LockWindowDevices(gomock.Any(), testTenant, testProduct, stored.Add(-biz.ProductDeleteWindow),
			500).Return(third, nil),
		e.window.EXPECT().LockDeviceGroups(gomock.Any(), testTenant, deviceIDs(third)).Return(nil),
		e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 1).Return(nil),
		e.tombstones.EXPECT().Tombstone(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F", floor).Return(stored, nil),
		e.window.EXPECT().LockWindowDevices(gomock.Any(), testTenant, testProduct, stored.Add(-biz.ProductDeleteWindow),
			500).Return(nil, nil),
		e.window.EXPECT().HasWindowDevices(gomock.Any(), testTenant, testProduct, stored.Add(-biz.ProductDeleteWindow)).
			Return(false, nil),
		e.window.EXPECT().CountRetainedDevices(gomock.Any(), testTenant, testProduct,
			stored.Add(-biz.ProductDeleteWindow)).Return(int64(3), nil),
	)
	var events []biz.Event
	var audits []biz.AuditEntry
	e.expectSoftDeletes(&events, &audits)

	res, err := e.uc.Handle(context.Background(), ev)
	require.NoError(t, err)
	assert.Equal(t, biz.ProductDeletionResult{DeleteTime: stored, Deleted: 503, Retained: 3}, res)
	assert.Equal(t, []string{"tx", "tx", "tx", "tx", "tx", "ro"}, e.txCalls)
	assert.Equal(t, map[string]int{biz.ProductDeletionCleaned: 1}, e.metrics.counts)
	assert.Equal(t, int64(3), e.metrics.retained)
	assert.Equal(t, map[string]int{"deleted:" + biz.DeleteCauseProductDeleted: 503}, e.devMetrics.counts)

	require.Len(t, events, 3*503)
	require.Len(t, audits, 503)
	assert.Equal(t, []string{"biz.DeviceDeleted", "biz.DeviceChanged", "biz.DeviceAccessRevoked"}, payloads(events[:3]))
	removed, ok := events[0].Payload.(biz.DeviceDeleted)
	require.True(t, ok)
	assert.Equal(t, biz.CauseProductDeleted, removed.Cause)
	assert.Equal(t, biz.RevokeDeleted, events[2].Payload.(biz.DeviceAccessRevoked).Reason)
	for _, ev := range events {
		require.NotNil(t, ev.Actor)
		assert.Equal(t, biz.Actor{Type: principal.TypeService, ID: "device", DisplayName: "device"}, *ev.Actor)
	}
	assert.Equal(t, "device.deleted", audits[0].Entity+"."+audits[0].Action)
	assert.Equal(t, "device", audits[0].Actor.ID)
}

// TestProductDeletedNothingToClean 覆盖窗口内没有设备：只写墓碑、不扣减用量，没有保留设备时不计数。
func TestProductDeletedNothingToClean(t *testing.T) {
	e := newPDEnv(t)
	e.productGone()
	ev := deletion()
	e.tombstones.EXPECT().Tombstone(gomock.Any(), testTenant, testProduct, ev.ProductKey, ev.DeleteTime).
		Return(ev.DeleteTime, nil)
	e.window.EXPECT().LockWindowDevices(gomock.Any(), testTenant, testProduct, gomock.Any(), 500).Return(nil, nil)
	e.window.EXPECT().HasWindowDevices(gomock.Any(), testTenant, testProduct, ev.DeleteTime.Add(-biz.ProductDeleteWindow)).
		Return(false, nil)
	e.window.EXPECT().CountRetainedDevices(gomock.Any(), testTenant, testProduct, gomock.Any()).Return(int64(0), nil)
	res, err := e.uc.Handle(context.Background(), ev)
	require.NoError(t, err)
	assert.Equal(t, biz.ProductDeletionResult{DeleteTime: ev.DeleteTime}, res)
	assert.Equal(t, int64(0), e.metrics.retained)
	assert.Empty(t, e.devMetrics.counts)
	assert.Equal(t, map[string]int{biz.ProductDeletionCleaned: 1}, e.metrics.counts)
}

// TestProductDeletedCleanFailures 覆盖清理途中的暂时性失败：已提交的批次照常计入删除数，本次计为 retry 并返回错误（重投时
// 墓碑保持不变，只删除未删完的部分）。
func TestProductDeletedCleanFailures(t *testing.T) {
	errDB := errors.New("db")
	tests := []struct {
		name        string
		expect      func(e *pdEnv)
		wantDeleted int
	}{
		{"tombstone_failure", func(e *pdEnv) {
			e.tombstones.EXPECT().Tombstone(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(time.Time{}, errDB)
		}, 0},
		{"lock_failure", func(e *pdEnv) {
			e.tombstones.EXPECT().Tombstone(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(testNow, nil)
			e.window.EXPECT().LockWindowDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), 500).
				Return(nil, errDB)
		}, 0},
		{"empty_batch_recheck_failure", func(e *pdEnv) {
			e.tombstones.EXPECT().Tombstone(gomock.Any(), testTenant, testProduct, gomock.Any(), gomock.Any()).
				Return(testNow, nil)
			e.window.EXPECT().LockWindowDevices(gomock.Any(), testTenant, testProduct, gomock.Any(), 500).
				Return(nil, nil)
			e.window.EXPECT().HasWindowDevices(gomock.Any(), testTenant, testProduct, testNow.Add(-biz.ProductDeleteWindow)).
				Return(false, errDB)
		}, 0},
		{"group_lock_failure", func(e *pdEnv) {
			e.tombstones.EXPECT().Tombstone(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(testNow, nil)
			e.window.EXPECT().LockWindowDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), 500).
				Return(windowDevices(0, 2), nil)
			e.window.EXPECT().LockDeviceGroups(gomock.Any(), testTenant, gomock.Any()).Return(errDB)
		}, 0},
		{"second_batch_usage_failure", func(e *pdEnv) {
			e.tombstones.EXPECT().Tombstone(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Times(2).Return(testNow, nil)
			gomock.InOrder(
				e.window.EXPECT().LockWindowDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), 500).
					Return(windowDevices(0, 500), nil),
				e.window.EXPECT().LockWindowDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), 500).
					Return(windowDevices(500, 1), nil),
			)
			gomock.InOrder(
				e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 500).Return(nil),
				e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 1).Return(errDB),
			)
		}, 500},
		{"count_retained_failure", func(e *pdEnv) {
			e.tombstones.EXPECT().Tombstone(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Times(2).Return(testNow, nil)
			gomock.InOrder(
				e.window.EXPECT().LockWindowDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), 500).
					Return(windowDevices(0, 1), nil),
				e.window.EXPECT().LockWindowDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), 500).
					Return(nil, nil),
			)
			e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 1).Return(nil)
			e.window.EXPECT().HasWindowDevices(gomock.Any(), testTenant, testProduct, gomock.Any()).Return(false, nil)
			e.window.EXPECT().CountRetainedDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(int64(0), errDB)
		}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newPDEnv(t)
			e.productGone()
			tt.expect(e)
			e.groupsLocked()
			var events []biz.Event
			var audits []biz.AuditEntry
			e.expectSoftDeletes(&events, &audits)
			_, err := e.uc.Handle(context.Background(), deletion())
			require.ErrorIs(t, err, errDB)
			assert.Equal(t, map[string]int{biz.ProductDeletionRetry: 1}, e.metrics.counts)
			want := map[string]int{}
			if tt.wantDeleted > 0 {
				want["deleted:"+biz.DeleteCauseProductDeleted] = tt.wantDeleted
			}
			assert.Equal(t, want, e.devMetrics.counts, "只计已提交批次的删除数")
		})
	}
}

// TestProductDeletedSoftDeleteFailure 覆盖逐台删除中的失败：事件或审计写入失败时整批回滚（返回错误，不扣减用量）。
func TestProductDeletedSoftDeleteFailure(t *testing.T) {
	e := newPDEnv(t)
	e.productGone()
	e.tombstones.EXPECT().Tombstone(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(testNow, nil)
	e.window.EXPECT().LockWindowDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), 500).
		Return(windowDevices(0, 2), nil)
	e.groupsLocked()
	e.devices.EXPECT().SoftDeleteDevice(gomock.Any(), testTenant, gomock.Any()).Return(nil, errBoom)
	_, err := e.uc.Handle(context.Background(), deletion())
	require.ErrorIs(t, err, errBoom)
	assert.Equal(t, map[string]int{biz.ProductDeletionRetry: 1}, e.metrics.counts)
}
