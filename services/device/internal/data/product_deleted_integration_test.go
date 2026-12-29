//go:build integration

package data_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// 产品删除处理仓储的集成测试（设计第 6.5、7.3 节，P-N-2）：墓碑只写一次、处理时尚无状态行时直接建墓碑行、墓碑与建设备的
// FOR SHARE 串行化、窗口内设备按 id 排序加锁与保留设备计数。

func (e *deviceEnv) tombstone(t *testing.T, tenant, product uuid.UUID, key string, at time.Time) (time.Time, error) {
	t.Helper()
	var got time.Time
	err := e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		var err error
		got, err = e.states.Tombstone(ctx, tenant, product, key, at)
		return err
	})
	return got, err
}

// stateRow 读取产品状态行（超级用户）。
func (e *deviceEnv) stateRow(t *testing.T, product uuid.UUID) (key string, tombstone, deleteTime *time.Time, by string) {
	t.Helper()
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT product_key, tombstone_time, product_delete_time, updated_by
FROM device_product_state WHERE product_id = $1`, product).Scan(&key, &tombstone, &deleteTime, &by))
	return key, tombstone, deleteTime, by
}

func TestTombstone(t *testing.T) {
	e := newDeviceEnv(t)
	tenant := idgen.New()
	first := testNow.Add(123456789 * time.Nanosecond)

	t.Run("no_state_row", func(t *testing.T) {
		product := idgen.New()
		got, err := e.tombstone(t, tenant, product, "z9Y8x7W6v5U", first)
		require.NoError(t, err)
		assert.True(t, first.Truncate(time.Microsecond).Equal(got))
		key, tomb, deleteTime, by := e.stateRow(t, product)
		assert.Equal(t, "z9Y8x7W6v5U", key)
		require.NotNil(t, tomb)
		require.NotNil(t, deleteTime)
		assert.True(t, got.Equal(*deleteTime))
		assert.Equal(t, "system:device", by)

		again, err := e.tombstone(t, tenant, product, "z9Y8x7W6v5U", first.Add(time.Hour))
		require.NoError(t, err)
		assert.True(t, got.Equal(again), "墓碑只写一次，重投取第一次的删除时间")
		_, tomb2, _, _ := e.stateRow(t, product)
		assert.True(t, tomb.Equal(*tomb2), "墓碑时间不变")
	})

	t.Run("existing_state_row", func(t *testing.T) {
		product := idgen.New()
		e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001")) // ShareProduct 建行（无墓碑）
		got, err := e.tombstone(t, tenant, product, "ignored0Key", first)
		require.NoError(t, err)
		assert.True(t, first.Truncate(time.Microsecond).Equal(got))
		key, tomb, _, _ := e.stateRow(t, product)
		assert.Equal(t, "a1B2c3D4e5F", key, "已有行的 productKey 不变")
		require.NotNil(t, tomb)
		_, err = e.tryInsert(t.Context(), newDevice(tenant, product, "a1B2c3D4e5F", "dev-0002"))
		require.ErrorContains(t, err, "true", "墓碑写入后建设备看到墓碑")
	})

	t.Run("product_key_taken", func(t *testing.T) {
		other := idgen.New()
		_, err := e.tombstone(t, tenant, other, "a1B2c3D4e5F", first)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
		var rows int
		require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM device_product_state WHERE product_id = $1`,
			other).Scan(&rows))
		assert.Zero(t, rows, "不建行，不影响已有产品")
	})
}

// TestTombstoneWaitsForCreate 覆盖墓碑与建设备的串行化（第 6.1、6.5 节）：建设备事务持有产品状态行的 FOR SHARE 时墓碑事务
// 等待；建设备提交后，墓碑事务中的窗口查询看到这台设备。
func TestTombstoneWaitsForCreate(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"))

	created, release := make(chan struct{}), make(chan struct{})
	createDone := make(chan error, 1)
	late := newDevice(tenant, product, "a1B2c3D4e5F", "dev-late")
	go func() {
		createDone <- e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
			if _, err := e.states.ShareProduct(ctx, tenant, product, "a1B2c3D4e5F"); err != nil {
				return err
			}
			if _, err := e.repo.InsertDevices(ctx, []*biz.Device{late}, []biz.SealedSecret{testSealed}); err != nil {
				return err
			}
			close(created)
			<-release
			return nil
		})
	}()
	<-created
	type lockResult struct {
		ids []uuid.UUID
		err error
	}
	result := make(chan lockResult, 1)
	go func() {
		var r lockResult
		r.err = e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
			eff, err := e.states.Tombstone(ctx, tenant, product, "a1B2c3D4e5F", time.Now())
			if err != nil {
				return err
			}
			devices, err := e.repo.LockWindowDevices(ctx, tenant, product, eff.Add(-biz.ProductDeleteWindow), 500)
			for _, d := range devices {
				r.ids = append(r.ids, d.ID)
			}
			return err
		})
		result <- r
	}()
	e.waitForLockWait(t, 1, "墓碑事务等待建设备事务的 FOR SHARE")
	close(release)
	require.NoError(t, <-createDone)
	r := <-result
	require.NoError(t, r.err)
	assert.Contains(t, r.ids, late.ID, "提交前创建的设备在窗口内")
	assert.Len(t, r.ids, 2)
}

// TestTombstoneQueuesBeforeLaterCreates 覆盖写墓碑的公平性：墓碑事务开始等待后，新到的建设备事务排在它之后并看到墓碑，
// 持续重叠的建设备不会让墓碑一直等待。
func TestTombstoneQueuesBeforeLaterCreates(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"))

	held, release := make(chan struct{}), make(chan struct{})
	first, tomb := make(chan error, 1), make(chan error, 1)
	go func() {
		first <- e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
			_, err := e.states.ShareProduct(ctx, tenant, product, "a1B2c3D4e5F")
			close(held)
			<-release
			return err
		})
	}()
	<-held
	go func() {
		_, err := e.tombstone(t, tenant, product, "a1B2c3D4e5F", time.Now())
		tomb <- err
	}()
	e.waitForLockWait(t, 1, "墓碑事务等待先到的建设备事务")
	type shareResult struct {
		tombstoned bool
		err        error
	}
	later := make(chan shareResult, 1)
	go func() {
		var r shareResult
		r.err = e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
			var err error
			r.tombstoned, err = e.states.ShareProduct(ctx, tenant, product, "a1B2c3D4e5F")
			return err
		})
		later <- r
	}()
	e.waitForLockWait(t, 2, "后到的建设备事务排在墓碑之后")
	close(release)
	require.NoError(t, <-first)
	require.NoError(t, <-tomb)
	r := <-later
	require.NoError(t, r.err)
	assert.True(t, r.tombstoned, "后到的建设备事务看到墓碑")
}

// 先让并发删除持有首批全部候选的行锁。清理语句已取快照并等待后再提交，迫使外层返回空批。
func TestProductDeletedRechecksEmptyBatch(t *testing.T) {
	e := newDeviceEnv(t)
	ctx := t.Context()
	tenant, product := idgen.New(), idgen.New()
	const key = "a1B2c3D4e5F"
	at := time.Now().UTC().Truncate(time.Microsecond)
	devices := make([]*biz.Device, 502)
	for i := range devices {
		devices[i] = newDevice(tenant, product, key, fmt.Sprintf("dev-%04d", i))
	}
	require.Len(t, e.insert(t, devices...), len(devices))
	last, retained := devices[500].ID, devices[501].ID
	e.exec(t, `UPDATE device SET created_at = CASE id WHEN $1 THEN $2::timestamptz
WHEN $3 THEN $4::timestamptz ELSE $5::timestamptz END WHERE tenant_id = $6`,
		last, at, retained, at.Add(-biz.ProductDeleteWindow), at.Add(-time.Minute), tenant)
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		return e.usage.AddDevices(ctx, tenant, len(devices), len(devices))
	}))

	ctrl := gomock.NewController(t)
	products := mock.NewMockDeletedProductVerifier(ctrl)
	products.EXPECT().VerifyProduct(gomock.Any(), tenant, product).Return(biz.Product{}, biz.ErrProductNotInCatalog)
	products.EXPECT().VerifyProductKey(gomock.Any(), key).Return(biz.Product{}, biz.ErrProductNotInCatalog)
	events, auditor := mock.NewMockEventPublisher(ctrl), mock.NewMockAuditor(ctrl)
	events.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	clk := clock.NewFake(at)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk, IDs: idgen.V7{}})
	uc := biz.NewProductDeletedUsecase(biz.ProductDeletedDeps{
		Tx: e.tx, Products: products, Tombstones: e.states, Devices: e.repo, DeviceRepo: e.repo, Usage: e.usage,
		Journal: data.NewScopeJournal(e.data, writer), Events: events, Auditor: auditor, Clock: clk,
		Metrics: (*data.ProductDeletedMetrics)(nil), DeviceMetrics: (*data.DeviceMetrics)(nil),
	})
	blocker, err := adminConn(t, e.db).Begin(ctx)
	require.NoError(t, err)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer func() {
		if err := blocker.Rollback(ctx); !errors.Is(err, pgx.ErrTxClosed) {
			assert.NoError(t, err)
		}
	}()
	tag, err := blocker.Exec(ctx, `UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL
WHERE tenant_id = $1 AND product_id = $2 AND id NOT IN ($3, $4)`, tenant, product, last, retained)
	require.NoError(t, err)
	require.Equal(t, int64(500), tag.RowsAffected())
	_, err = blocker.Exec(ctx, `UPDATE device_tenant_usage SET device_count = 2, device_count_v2 = 2
WHERE tenant_id = $1`, tenant)
	require.NoError(t, err)
	var res biz.ProductDeletionResult
	var handleErr error
	wg.Go(func() {
		res, handleErr = uc.Handle(ctx, biz.ProductDeletion{
			TenantID: tenant, ProductID: product, ProductKey: key, DeleteTime: at,
		})
	})
	e.waitForLockWait(t, 1, "清理尚未等到首批设备行锁")
	require.NoError(t, blocker.Commit(ctx))
	wg.Wait()
	require.NoError(t, handleErr)
	assert.Equal(t, biz.ProductDeletionResult{DeleteTime: at, Deleted: 1, Retained: 1}, res)
	var remaining []uuid.UUID
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT array_agg(id) FROM device
WHERE tenant_id = $1 AND product_id = $2 AND deleted_at IS NULL`, tenant, product).Scan(&remaining))
	assert.Equal(t, []uuid.UUID{retained}, remaining, "只保留恰好在窗口下界的设备")
	var count int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT device_count FROM device_tenant_usage WHERE tenant_id = $1`,
		tenant).Scan(&count))
	assert.Equal(t, 1, count)
}

// 空窗口也要等墓碑提交成功。延迟触发器只在提交时失败，不能提前统计保留设备或确认事件。
func TestProductDeletedEmptyCommitFailure(t *testing.T) {
	e := newDeviceEnv(t)
	ctx := t.Context()
	ev := biz.ProductDeletion{
		TenantID: idgen.New(), ProductID: idgen.New(), ProductKey: "a1B2c3D4e5F",
		DeleteTime: time.Now().UTC().Truncate(time.Microsecond),
	}
	e.exec(t, `CREATE FUNCTION fail_commit() RETURNS trigger AS $$
BEGIN RAISE EXCEPTION 'commit rejected'; END $$ LANGUAGE plpgsql`)
	e.exec(t, `CREATE CONSTRAINT TRIGGER reject_tombstone AFTER INSERT ON device_product_state
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_commit()`)
	ctrl := gomock.NewController(t)
	p := mock.NewMockDeletedProductVerifier(ctrl)
	p.EXPECT().VerifyProduct(gomock.Any(), ev.TenantID, ev.ProductID).Times(2).
		Return(biz.Product{}, biz.ErrProductNotInCatalog)
	p.EXPECT().VerifyProductKey(gomock.Any(), ev.ProductKey).Times(2).Return(biz.Product{}, biz.ErrProductNotInCatalog)
	uc := biz.NewProductDeletedUsecase(biz.ProductDeletedDeps{
		Tx: e.tx, Products: p, Tombstones: e.states, Devices: e.repo, Clock: clock.NewFake(ev.DeleteTime),
		Metrics: (*data.ProductDeletedMetrics)(nil),
	})
	res, err := uc.Handle(ctx, ev)
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	require.True(t, ok, "提交应失败，实际为 %v", err)
	assert.Equal(t, "commit rejected", pgErr.Message)
	assert.Empty(t, res)
	var rows int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM device_product_state WHERE product_id = $1`,
		ev.ProductID).Scan(&rows))
	assert.Zero(t, rows)
	e.exec(t, "DROP TRIGGER reject_tombstone ON device_product_state")
	res, err = uc.Handle(ctx, ev)
	require.NoError(t, err)
	assert.Equal(t, biz.ProductDeletionResult{DeleteTime: ev.DeleteTime}, res)
	_, tomb, effective, _ := e.stateRow(t, ev.ProductID)
	require.NotNil(t, tomb)
	require.NotNil(t, effective)
	assert.True(t, ev.DeleteTime.Equal(*effective))
}

func TestWindowDevicesAndRetained(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product, otherProduct := idgen.New(), idgen.New(), idgen.New()
	var recent []*biz.Device
	for i := range 5 {
		recent = append(recent, newDevice(tenant, product, "a1B2c3D4e5F", "new-"+string(rune('a'+i))+"xyz"))
	}
	recent = e.insert(t, recent...)
	old := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "old-0001"),
		newDevice(tenant, product, "a1B2c3D4e5F", "old-0002"), newDevice(tenant, product, "a1B2c3D4e5F", "old-0003"))
	e.insert(t, newDevice(tenant, otherProduct, "b2C3d4E5f6G", "other-0001"))
	since := time.Now().Add(-time.Hour)
	for _, d := range old {
		e.exec(t, `UPDATE device SET created_at = $1 WHERE id = $2`, since.Add(-time.Minute), d.ID)
	}
	e.exec(t, `UPDATE device SET created_at = $1 WHERE id = $2`, since, old[2].ID) // 恰好在窗口起点：保留
	e.exec(t, `UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL WHERE id = $1`, recent[4].ID)
	e.exec(t, `UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL WHERE id = $1`, old[0].ID)

	lock := func(limit int) []uuid.UUID {
		var ids []uuid.UUID
		require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			devices, err := e.repo.LockWindowDevices(ctx, tenant, product, since, limit)
			for _, d := range devices {
				assert.Equal(t, product, d.ProductID)
				assert.Equal(t, "a1B2c3D4e5F", d.ProductKey)
				ids = append(ids, d.ID)
			}
			return err
		}))
		return ids
	}
	want := []uuid.UUID{recent[0].ID, recent[1].ID, recent[2].ID, recent[3].ID}
	slices.SortFunc(want, func(a, b uuid.UUID) int { return slices.Compare(a[:], b[:]) })
	assert.Equal(t, want, lock(500), "窗口内未删除的设备按 id 升序")
	assert.Equal(t, want[:2], lock(2), "每批至多 limit 台")

	var retained int64
	require.NoError(t, e.tx.InReadOnly(t.Context(), tenant, func(ctx context.Context) error {
		var err error
		retained, err = e.repo.CountRetainedDevices(ctx, tenant, product, since)
		return err
	}))
	assert.Equal(t, int64(2), retained, "窗口之前创建、未删除的设备")
}

// TestProductDeletedCrossTenant 覆盖租户隔离：租户 B 的事务以租户 A 的产品 ID 写墓碑、查窗口与保留设备，只作用于 B 自己的
// 产品状态行（新建一行），不改 A 的产品状态行，看不到也不锁 A 的设备（tenant_id 条件 + RLS）。
func TestProductDeletedCrossTenant(t *testing.T) {
	e := newDeviceEnv(t)
	tenantA, tenantB, product := idgen.New(), idgen.New(), idgen.New()
	victims := e.insert(t, newDevice(tenantA, product, "a1B2c3D4e5F", "victim-01"),
		newDevice(tenantA, product, "a1B2c3D4e5F", "victim-02"))

	_, err := e.tombstone(t, tenantB, product, "a1B2c3D4e5F", time.Now())
	require.NoError(t, err)
	var tombA *time.Time
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT tombstone_time FROM device_product_state
WHERE tenant_id = $1 AND product_id = $2`, tenantA, product).Scan(&tombA))
	assert.Nil(t, tombA, "租户 A 的产品状态行没有墓碑")
	_, err = e.tryInsert(t.Context(), newDevice(tenantA, product, "a1B2c3D4e5F", "victim-03"))
	require.NoError(t, err, "租户 A 仍可在该产品下建设备")

	var (
		locked   []*biz.Device
		retained int64
	)
	require.NoError(t, e.tx.InTx(t.Context(), tenantB, func(ctx context.Context) error {
		var err error
		if locked, err = e.repo.LockWindowDevices(ctx, tenantB, product, time.Now().Add(-time.Hour), 500); err != nil {
			return err
		}
		retained, err = e.repo.CountRetainedDevices(ctx, tenantB, product, time.Now().Add(time.Hour))
		return err
	}))
	assert.Empty(t, locked, "看不到租户 A 的设备")
	assert.Zero(t, retained)
	for _, d := range victims {
		got, err := e.get(t, tenantA, d.ID)
		require.NoError(t, err)
		assert.Equal(t, d.Revision, got.Revision, "租户 A 的设备未被删除或修改")
	}
}

// TestLockDeviceGroups 覆盖整批设备所在分组的排序加锁（第 6.1 节）：同一租户两个产品的清理批次中设备交叉分布在两个分组
// （a1∈g2、a2∈g1、b1∈g1、b2∈g2）。批次 A 一次锁住 g1、g2（不锁已删除的分组）后，批次 B 在分组锁上等待而不是各持一个
// 分组互等；A 逐台软删除（先 a1 后 a2）提交后 B 完成，两个事务都不因死锁中止。
func TestLockDeviceGroups(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, productA, productB := idgen.New(), idgen.New(), idgen.New()
	a := e.insert(t, newDevice(tenant, productA, "a1B2c3D4e5F", "a-0001"), newDevice(tenant, productA, "a1B2c3D4e5F",
		"a-0002"))
	b := e.insert(t, newDevice(tenant, productB, "b2C3d4E5f6G", "b-0001"), newDevice(tenant, productB, "b2C3d4E5f6G",
		"b-0002"))
	groups := []uuid.UUID{idgen.New(), idgen.New(), idgen.New()}
	slices.SortFunc(groups, func(x, y uuid.UUID) int { return slices.Compare(x[:], y[:]) })
	g1, g2, gDeleted := groups[0], groups[1], groups[2]
	for _, g := range []struct {
		id      uuid.UUID
		members []uuid.UUID
		deleted bool
	}{{g1, []uuid.UUID{a[1].ID, b[0].ID}, false}, {g2, []uuid.UUID{a[0].ID, b[1].ID}, false}, {gDeleted, []uuid.UUID{a[0].ID}, true}} {
		var deletedAt *time.Time
		if g.deleted {
			now := time.Now()
			deletedAt = &now
		}
		e.exec(t, `INSERT INTO device_group (id, tenant_id, display_name, type, member_count, deleted_at, created_by,
updated_by) VALUES ($1, $2, $3, 'static', $4, $5, 's', 's')`, g.id, tenant, "g-"+g.id.String(), len(g.members),
			deletedAt)
		for _, m := range g.members {
			e.exec(t, `INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
VALUES ($1, $2, $3, $4, 's', 's')`, idgen.New(), tenant, g.id, m)
		}
	}

	// batch 模拟一个清理批次：设备行 FOR UPDATE → 整批分组 → 按给定顺序逐台软删除
	batch := func(ctx context.Context, devices []*biz.Device, locked chan<- struct{}, release <-chan struct{}) error {
		return e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
			ids := make([]uuid.UUID, 0, len(devices))
			for _, d := range devices {
				if _, err := e.repo.GetDevice(ctx, tenant, d.ID, biz.LockUpdate); err != nil {
					return err
				}
				ids = append(ids, d.ID)
			}
			if err := e.repo.LockDeviceGroups(ctx, tenant, ids); err != nil {
				return err
			}
			if locked != nil {
				close(locked)
				<-release
			}
			for _, d := range devices {
				if _, err := e.repo.SoftDeleteDevice(ctx, tenant, d.ID); err != nil {
					return err
				}
			}
			return nil
		})
	}
	locked, release := make(chan struct{}), make(chan struct{})
	doneA, doneB := make(chan error, 1), make(chan error, 1)
	go func() { doneA <- batch(context.Background(), a, locked, release) }()
	<-locked
	nowait := func(id uuid.UUID) error {
		_, err := e.admin.Exec(t.Context(), `SELECT id FROM device_group WHERE id = $1 FOR UPDATE NOWAIT`, id)
		return err
	}
	require.ErrorContains(t, nowait(g1), "55P03", "g1 已被批次 A 锁住")
	require.ErrorContains(t, nowait(g2), "55P03", "g2 已被批次 A 锁住")
	require.NoError(t, nowait(gDeleted), "已删除的分组不加锁")

	go func() { doneB <- batch(context.Background(), b, nil, nil) }()
	e.waitForLockWait(t, 1, "批次 B 等待分组锁")
	close(release)
	require.NoError(t, <-doneA)
	require.NoError(t, <-doneB)

	var counts []int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT array_agg(member_count ORDER BY id) FROM device_group
WHERE id = ANY($1)`, []uuid.UUID{g1, g2}).Scan(&counts))
	assert.Equal(t, []int{0, 0}, counts)
}
