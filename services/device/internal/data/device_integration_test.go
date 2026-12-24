//go:build integration

package data_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// deviceEnv 是设备仓储集成测试的环境：独立测试库、业务池上的仓储与超级用户连接（准备连接状态等夹具，不受 RLS 约束）。
type deviceEnv struct {
	db     *testutil.DB
	admin  *pgx.Conn
	data   *data.Data
	tx     *data.Transactor
	repo   *data.DeviceRepo
	query  *data.DeviceQueryRepo
	refs   *data.FilterRefRepo
	states *data.ProductStateRepo
	usage  *data.UsageRepo
}

func newDeviceEnv(t *testing.T) *deviceEnv {
	t.Helper()
	d := testutil.NewDB(t, pg, clock.Real())
	dt := data.New(d.App, clock.Real(), idgen.V7{})
	return &deviceEnv{
		db: d, admin: adminConn(t, d), data: dt, tx: data.NewTransactor(dt), repo: data.NewDeviceRepo(dt),
		query: data.NewDeviceQueryRepo(dt), refs: data.NewFilterRefRepo(dt), states: data.NewProductStateRepo(dt),
		usage: data.NewUsageRepo(dt, nil),
	}
}

// newDevice 返回待写入的设备。
func newDevice(tenant, product uuid.UUID, productKey, name string) *biz.Device {
	return &biz.Device{
		ID: idgen.New(), TenantID: tenant, ProductID: product, ProductKey: productKey, Name: name, Enabled: true,
		CredentialRevision: 1, Revision: 1, CreatedBy: "user:" + idgen.New().String(), UpdatedBy: "user:u",
	}
}

var testSealed = biz.SealedSecret{Cipher: []byte("cipher-bytes"), KeyVersion: 1}

// insert 在一个事务内写入同一产品下的设备（先 FOR SHARE 产品状态行），返回实际写入的设备。
func (e *deviceEnv) insert(t *testing.T, devices ...*biz.Device) []*biz.Device {
	t.Helper()
	out, err := e.tryInsert(t.Context(), devices...)
	require.NoError(t, err)
	return out
}

// tryInsert 同 insert，但返回错误而不断言（可在测试 goroutine 之外调用）。
func (e *deviceEnv) tryInsert(ctx context.Context, devices ...*biz.Device) ([]*biz.Device, error) {
	var out []*biz.Device
	err := e.tx.InTx(ctx, devices[0].TenantID, func(ctx context.Context) error {
		tomb, err := e.states.ShareProduct(ctx, devices[0].TenantID, devices[0].ProductID, devices[0].ProductKey)
		if err != nil || tomb {
			return fmt.Errorf("产品状态行: %v %w", tomb, err)
		}
		secrets := make([]biz.SealedSecret, len(devices))
		for i := range secrets {
			secrets[i] = testSealed
		}
		out, err = e.repo.InsertDevices(ctx, devices, secrets)
		return err
	})
	return out, err
}

// exec 以超级用户执行夹具 SQL。
func (e *deviceEnv) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := e.admin.Exec(t.Context(), sql, args...)
	require.NoError(t, err)
}

// connect 写入设备的连接状态与激活时间（夹具）。
func (e *deviceEnv) connect(t *testing.T, d *biz.Device, state string, at time.Time) {
	t.Helper()
	e.exec(t, `UPDATE device SET activate_time = $1 WHERE id = $2`, at, d.ID)
	if state != "" {
		e.exec(t, `INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch, change_time, created_by,
updated_by) VALUES ($1, $2, $3, $4, 1, $5, 's', 's')`, idgen.New(), d.TenantID, d.ID, state, at)
	}
}

func (e *deviceEnv) get(t *testing.T, tenant, id uuid.UUID) (*biz.Device, error) {
	t.Helper()
	var out *biz.Device
	err := e.tx.InReadOnly(t.Context(), tenant, func(ctx context.Context) error {
		var err error
		out, err = e.repo.GetDevice(ctx, tenant, id, biz.LockNone)
		return err
	})
	return out, err
}

func TestDeviceRepoLifecycle(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	org := idgen.New()
	full := newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001")
	full.DeviceSettings = biz.DeviceSettings{
		DisplayName: "一号", Tags: map[string]string{"region": "sh", "line": "a"}, OrgID: org,
		Location: &biz.Location{Longitude: 120.5, Latitude: 30.25, Altitude: -5, CoordinateSystem: biz.CoordGCJ02},
	}
	bare := newDevice(tenant, product, "a1B2c3D4e5F", "dev-0002")
	created := e.insert(t, full, bare)
	require.Len(t, created, 2)
	assert.Equal(t, full.DeviceSettings, created[0].DeviceSettings)
	assert.False(t, created[0].CreatedAt.IsZero())

	got, err := e.get(t, tenant, full.ID)
	require.NoError(t, err)
	assert.Equal(t, created[0], got, "写入后直接返回的设备与读出的相同")
	assert.Nil(t, got.Connectivity)
	// 分页与导出按固定列序批量扫描。与逐条读取逐字段对照，覆盖可空的设备和连接列。
	e.connect(t, full, "online", testNow)
	connected, err := e.get(t, tenant, full.ID)
	require.NoError(t, err)
	require.NotNil(t, connected.Connectivity)
	require.NoError(t, e.tx.InSnapshot(t.Context(), tenant, func(ctx context.Context) error {
		page, err := e.query.ListDevices(ctx, tenant, biz.DeviceQuery{
			Scope: authz.ScopeFilter{TenantID: tenant.String(), Unrestricted: true}, Limit: 2,
		})
		if err != nil {
			return err
		}
		assert.ElementsMatch(t, []*biz.Device{connected, created[1]}, page)
		return nil
	}))
	_, err = e.get(t, idgen.New(), full.ID)
	assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err), "他租户不可见")

	// 更新、启停、重置密钥都 revision + 1
	err = e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		next := got.Clone()
		next.DisplayName, next.Tags, next.Location, next.OrgID = "", nil, nil, uuid.Nil
		updated, err := e.repo.UpdateSettings(ctx, next)
		if err != nil {
			return err
		}
		assert.Equal(t, int64(2), updated.Revision)
		assert.Equal(t, biz.DeviceSettings{}, updated.DeviceSettings)
		disabled, err := e.repo.SetEnabled(ctx, tenant, full.ID, false)
		if err != nil {
			return err
		}
		assert.False(t, disabled.Enabled)
		reset, err := e.repo.UpdateSecret(ctx, tenant, full.ID, biz.SealedSecret{Cipher: []byte("new"), KeyVersion: 2})
		if err != nil {
			return err
		}
		assert.Equal(t, int64(4), reset.Revision)
		assert.Equal(t, int64(2), reset.CredentialRevision)
		_, err = e.repo.SetEnabled(ctx, tenant, idgen.New(), true)
		assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err))
		return nil
	})
	require.NoError(t, err)

	var secrets []biz.DeviceSecretRecord
	require.NoError(t, e.tx.InReadOnly(t.Context(), tenant, func(ctx context.Context) error {
		secrets, err = e.repo.GetSecrets(ctx, tenant, []uuid.UUID{full.ID, bare.ID, idgen.New()})
		return err
	}))
	require.Len(t, secrets, 2, "不存在的 ID 不在结果中")
	for _, s := range secrets {
		if s.Device.ID == full.ID {
			assert.Equal(t, biz.SealedSecret{Cipher: []byte("new"), KeyVersion: 2}, s.Sealed)
		} else {
			assert.Equal(t, testSealed, s.Sealed)
		}
	}

	// 锁读取在事务外报错
	_, err = e.repo.GetDevice(t.Context(), tenant, full.ID, biz.LockUpdate)
	require.Error(t, err)
}

// TestSoftDeleteDeviceCleansUp 覆盖删除的清理（第 6.1、6.4 节）：所在静态分组的成员行删除且 member_count 减 1、连接状态行
// 删除、密文清空、设备不再可见；同名设备可以再创建且 ID 不同。
func TestSoftDeleteDeviceCleansUp(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	dev := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"))[0]
	other := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0002"))[0]
	e.connect(t, dev, "online", testNow)
	g1, g2, gDeleted := idgen.New(), idgen.New(), idgen.New()
	for _, g := range []struct {
		id      uuid.UUID
		members []uuid.UUID
		deleted bool
	}{{g1, []uuid.UUID{dev.ID, other.ID}, false}, {g2, []uuid.UUID{dev.ID}, false}, {gDeleted, nil, true}} {
		var deletedAt *time.Time
		if g.deleted {
			deletedAt = &testNow
		}
		e.exec(t, `INSERT INTO device_group (id, tenant_id, display_name, type, member_count, deleted_at, created_by,
updated_by) VALUES ($1, $2, $3, 'static', $4, $5, 's', 's')`, g.id, tenant, "g-"+g.id.String(), len(g.members),
			deletedAt)
		for _, m := range g.members {
			e.exec(t, `INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
VALUES ($1, $2, $3, $4, 's', 's')`, idgen.New(), tenant, g.id, m)
		}
	}

	var deleted *biz.Device
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if _, err := e.repo.GetDevice(ctx, tenant, dev.ID, biz.LockUpdate); err != nil {
			return err
		}
		var err error
		deleted, err = e.repo.SoftDeleteDevice(ctx, tenant, dev.ID)
		return err
	}))
	assert.Equal(t, dev.Revision+1, deleted.Revision)

	var members, conn int
	require.NoError(t, e.admin.QueryRow(t.Context(),
		`SELECT count(*) FROM device_group_member WHERE device_id = $1`, dev.ID).Scan(&members))
	require.NoError(t, e.admin.QueryRow(t.Context(),
		`SELECT count(*) FROM device_connectivity WHERE device_id = $1`, dev.ID).Scan(&conn))
	assert.Zero(t, members)
	assert.Zero(t, conn)
	counts := map[uuid.UUID]int{}
	rows, err := e.admin.Query(t.Context(), `SELECT id, member_count FROM device_group WHERE tenant_id = $1`, tenant)
	require.NoError(t, err)
	for rows.Next() {
		var id uuid.UUID
		var n int
		require.NoError(t, rows.Scan(&id, &n))
		counts[id] = n
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, map[uuid.UUID]int{g1: 1, g2: 0, gDeleted: 0}, counts)
	var cipherNull, versionNull bool
	var deletedAt *time.Time
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT secret_cipher IS NULL, key_version IS NULL, deleted_at
FROM device WHERE id = $1`, dev.ID).Scan(&cipherNull, &versionNull, &deletedAt))
	assert.True(t, cipherNull, "删除后设备行不再有密文")
	assert.True(t, versionNull)
	assert.NotNil(t, deletedAt)
	_, err = e.get(t, tenant, dev.ID)
	assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err))

	again := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"))
	require.Len(t, again, 1, "删除后同名可再创建")
	assert.NotEqual(t, dev.ID, again[0].ID)
}

// TestInsertDevicesNameConflict 覆盖同名冲突：ON CONFLICT DO NOTHING 不中止事务（未写入的设备不在结果中），并发创建同名
// 设备只有一个成功。
func TestInsertDevicesNameConflict(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"))
	got := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0002"),
		newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"), newDevice(tenant, product, "a1B2c3D4e5F", "dev-0003"))
	assert.Equal(t, []string{"dev-0002", "dev-0003"}, []string{got[0].Name, got[1].Name})
	other := e.insert(t, newDevice(tenant, idgen.New(), "b2C3d4E5f6G", "dev-0001"))
	assert.Len(t, other, 1, "名称只在产品内唯一")

	const workers = 8
	var wg sync.WaitGroup
	inserted := make([]int, workers)
	errs := make([]error, workers)
	start := make(chan struct{})
	for i := range workers {
		wg.Go(func() {
			<-start
			out, err := e.tryInsert(t.Context(), newDevice(tenant, product, "a1B2c3D4e5F", "dev-race"))
			inserted[i], errs[i] = len(out), err
		})
	}
	close(start)
	wg.Wait()
	sum := 0
	for i, n := range inserted {
		require.NoError(t, errs[i], "同名冲突不中止事务")
		sum += n
	}
	assert.Equal(t, 1, sum, "并发创建同名设备只有一个成功")
}

// TestShareProductSerializesWithTombstone 覆盖墓碑的串行化（P-N-2）：写墓碑的事务持有 FOR UPDATE 时，建设备事务的
// FOR SHARE 等待其提交，之后看到墓碑。
func TestShareProductSerializesWithTombstone(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"))

	holder, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, e.db.Database.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Close(context.Background()) })
	lockTx, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = lockTx.Exec(t.Context(), `SELECT 1 FROM device_product_state WHERE product_id = $1 FOR UPDATE`, product)
	require.NoError(t, err)
	_, err = lockTx.Exec(t.Context(), `UPDATE device_product_state SET tombstone_time = now(), product_delete_time = now()
WHERE product_id = $1`, product)
	require.NoError(t, err)

	type shareResult struct {
		tomb bool
		err  error
	}
	result := make(chan shareResult, 1)
	go func() {
		var r shareResult
		r.err = e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			var err error
			r.tomb, err = e.states.ShareProduct(ctx, tenant, product, "a1B2c3D4e5F")
			return err
		})
		result <- r
	}()
	require.Eventually(t, func() bool {
		var waiting int
		err := e.admin.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND
wait_event_type = 'Lock'`, e.db.Database.Name).Scan(&waiting)
		return err == nil && waiting == 1
	}, 10*time.Second, 20*time.Millisecond, "建设备事务等待墓碑事务")
	require.NoError(t, lockTx.Commit(t.Context()))
	r := <-result
	require.NoError(t, r.err)
	assert.True(t, r.tomb, "提交后看到墓碑")

	var fresh bool
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		var err error
		fresh, err = e.states.ShareProduct(ctx, tenant, idgen.New(), "b2C3d4E5f6G")
		return err
	}))
	assert.False(t, fresh, "首次出现的产品建行且无墓碑")

	// productKey 已被同租户的另一产品占用：product 保证 productKey 不复用，出现即数据不一致，返回 INTERNAL 且不建行
	other := idgen.New()
	err = e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		_, err := e.states.ShareProduct(ctx, tenant, other, "a1B2c3D4e5F")
		return err
	})
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, "products/"+other.String(), xe.Metadata()["product"])
	var rows int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM device_product_state WHERE product_id = $1`,
		other).Scan(&rows))
	assert.Zero(t, rows)
}

func TestUsageDevices(t *testing.T) {
	e := newDeviceEnv(t)
	tenant := idgen.New()
	run := func(fn func(ctx context.Context) error) error { return e.tx.InTx(t.Context(), tenant, fn) }
	require.NoError(t, run(func(ctx context.Context) error { return e.usage.AddDevices(ctx, tenant, 3, 5) }))
	require.NoError(t, run(func(ctx context.Context) error { return e.usage.AddDevices(ctx, tenant, 2, 5) }), "恰好到上限")
	checkUsage(t, e.admin, tenant, []int64{5, 0, 0, 0, 0})
	err := run(func(ctx context.Context) error { return e.usage.AddDevices(ctx, tenant, 1, 5) })
	assert.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, biz.QuotaDevicesPerTenant, xe.Metadata()["quota"])
	require.NoError(t, run(func(ctx context.Context) error { return e.usage.RemoveDevices(ctx, tenant, 5) }))
	checkUsage(t, e.admin, tenant, []int64{0, 0, 0, 0, 0})
	err = run(func(ctx context.Context) error { return e.usage.RemoveDevices(ctx, tenant, 1) })
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "减到负数说明与设备表不一致")
	err = e.tx.InTx(t.Context(), idgen.New(), func(ctx context.Context) error {
		return e.usage.RemoveDevices(ctx, uuid.Nil, 1)
	})
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "用量行缺失")
}

// TestUsageDevicesConcurrent 覆盖第 17 节「配额边界并发不超额」：新租户（用量行尚不存在）的 8 个事务同时各加 2 台、上限 5，
// 只有 2 个成功，其余返回 QUOTA_EXCEEDED，最终计数为 4。
func TestUsageDevicesConcurrent(t *testing.T) {
	e := newDeviceEnv(t)
	tenant := idgen.New()
	const workers, per, limit = 8, 2, 5
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			errs[i] = e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
				return e.usage.AddDevices(ctx, tenant, per, limit)
			})
		})
	}
	close(start)
	wg.Wait()
	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
			continue
		}
		assert.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err), "其余为配额不足：%v", err)
	}
	assert.Equal(t, limit/per, ok, "成功数不超过上限")
	var count int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT device_count FROM device_tenant_usage WHERE tenant_id = $1`,
		tenant).Scan(&count))
	assert.Equal(t, ok*per, count)
}

// filterFixture 是 DSL 语义测试的数据集：一个租户内覆盖 5 种状态、标签、部门、两个产品、静态与动态分组，另有已删除的
// 设备与他租户的设备（永远不出现在结果中）。
type filterFixture struct {
	tenant, p1, p2, orgA, gStatic, gDynamic uuid.UUID
	byName                                  map[string]*biz.Device
}

func newFilterFixture(t *testing.T, e *deviceEnv) *filterFixture {
	t.Helper()
	f := &filterFixture{
		tenant: idgen.New(), p1: idgen.New(), p2: idgen.New(), orgA: idgen.New(), gStatic: idgen.New(),
		gDynamic: idgen.New(), byName: map[string]*biz.Device{},
	}
	mk := func(product uuid.UUID, key, name, display string, tags map[string]string, org uuid.UUID) *biz.Device {
		d := newDevice(f.tenant, product, key, name)
		d.DisplayName, d.Tags, d.OrgID = display, tags, org
		got := e.insert(t, d)[0]
		f.byName[name] = got
		return got
	}
	online := mk(f.p1, "KEY1aaaa", "sensor-01", "客厅温度计", map[string]string{"region": "sh", "line": "a"}, f.orgA)
	offline := mk(f.p1, "KEY1aaaa", "sensor-02", "卧室", map[string]string{"region": "bj"}, idgen.New())
	noConn := mk(f.p1, "KEY1aaaa", "sensor_3", "", nil, uuid.Nil)
	sleeping := mk(f.p2, "KEY2bbbb", "gw-01", "", nil, uuid.Nil)
	mk(f.p2, "KEY2bbbb", "gw-02", "", map[string]string{"region": "sh"}, uuid.Nil)
	disabled := mk(f.p1, "KEY1aaaa", "sensorX4", "", nil, uuid.Nil)
	gone := mk(f.p1, "KEY1aaaa", "gone-01", "", map[string]string{"region": "sh"}, uuid.Nil)
	delete(f.byName, "gone-01")
	e.connect(t, online, "online", testNow)
	e.connect(t, offline, "offline", testNow.Add(time.Hour))
	e.connect(t, noConn, "", testNow)
	e.connect(t, sleeping, "sleeping", testNow)
	e.connect(t, disabled, "online", testNow)
	e.exec(t, `UPDATE device SET enabled = false WHERE id = $1`, disabled.ID)
	e.exec(t, `UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL WHERE id = $1`, gone.ID)
	e.insert(t, newDevice(idgen.New(), f.p1, "KEY1aaaa", "sensor-01")) // 他租户同名设备
	e.exec(t, `INSERT INTO device_group (id, tenant_id, display_name, type, member_count, created_by, updated_by)
VALUES ($1, $2, 'static', 'static', 2, 's', 's')`, f.gStatic, f.tenant)
	for _, m := range []*biz.Device{online, offline} {
		e.exec(t, `INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
VALUES ($1, $2, $3, $4, 's', 's')`, idgen.New(), f.tenant, f.gStatic, m.ID)
	}
	e.exec(t, `INSERT INTO device_group (id, tenant_id, display_name, type, filter, created_by, updated_by)
VALUES ($1, $2, 'dynamic', 'dynamic', 'tags.region = "sh"', 's', 's')`, f.gDynamic, f.tenant)
	return f
}

// names 返回设备名（排序；没有设备时为 nil）。
func names(ds []*biz.Device) []string {
	if len(ds) == 0 {
		return nil
	}
	out := make([]string, 0, len(ds))
	for _, d := range ds {
		out = append(out, d.Name)
	}
	slices.Sort(out)
	return out
}

// list 解析并执行条件，返回全部匹配的设备名（排序）。
func (e *deviceEnv) list(t *testing.T, tenant uuid.UUID, src string, scope authz.ScopeFilter) ([]string, error) {
	t.Helper()
	parsed, err := biz.ParseDeviceFilter(src)
	if err != nil {
		return nil, err
	}
	var out []*biz.Device
	err = e.tx.InSnapshot(t.Context(), tenant, func(ctx context.Context) error {
		filter, err := biz.ResolveDeviceFilter(ctx, e.refs, tenant, parsed)
		if err != nil {
			return err
		}
		out, err = e.query.ListDevices(ctx, tenant, biz.DeviceQuery{Filter: filter, Scope: scope, Limit: 1000})
		if err != nil {
			return err
		}
		n, err := e.query.CountDevices(ctx, tenant, filter, scope, 1000)
		if err == nil && int(n) != len(out) {
			return fmt.Errorf("计数 %d 与列表 %d 不一致", n, len(out))
		}
		return err
	})
	return names(out), err
}

// TestDeviceFilterSemantics 在真实库上核对第 5.5.2、5.5.3 节的编译语义：state 的 5 个取值 × = / !=、缺失值与 NOT 的二值语义、
// 前缀的转义、product_key 解析、静态与动态分组、数据范围与 DSL 取交集，以及 DSL 示例的结果。
func TestDeviceFilterSemantics(t *testing.T) {
	e := newDeviceEnv(t)
	f := newFilterFixture(t, e)
	all := []string{"gw-01", "gw-02", "sensor-01", "sensor-02", "sensorX4", "sensor_3"}
	without := func(excluded ...string) []string {
		return slices.DeleteFunc(slices.Clone(all), func(s string) bool { return slices.Contains(excluded, s) })
	}
	future := `"2099-01-01T00:00:00Z"`
	tests := []struct {
		src  string
		want []string
	}{
		{``, all},
		{`state=STATE_ONLINE`, []string{"sensor-01"}},
		{`state!=STATE_ONLINE`, without("sensor-01")},
		{`state=STATE_OFFLINE`, []string{"sensor-02", "sensor_3"}},
		{`state!=STATE_OFFLINE`, without("sensor-02", "sensor_3")},
		{`state=STATE_SLEEPING`, []string{"gw-01"}},
		{`state!=STATE_SLEEPING`, without("gw-01")},
		{`state=STATE_INACTIVE`, []string{"gw-02"}},
		{`state!=STATE_INACTIVE`, without("gw-02")},
		{`state=STATE_DISABLED`, []string{"sensorX4"}},
		{`state!=STATE_DISABLED`, without("sensorX4")},
		{`product_key="KEY1aaaa"`, []string{"sensor-01", "sensor-02", "sensorX4", "sensor_3"}},
		{`product_key!="KEY1aaaa"`, []string{"gw-01", "gw-02"}},
		{`product_key="ZZZZzzzz"`, nil},
		{`product_key!="ZZZZzzzz"`, all},
		{`device_name="sensor_*"`, []string{"sensor_3"}},
		{`device_name="sensor*"`, []string{"sensor-01", "sensor-02", "sensorX4", "sensor_3"}},
		{`device_name="gw-01"`, []string{"gw-01"}},
		{`device_name!="gw-01"`, without("gw-01")},
		{`display_name="客厅*"`, []string{"sensor-01"}},
		{`display_name="卧室"`, []string{"sensor-02"}},
		{`tags.region="sh"`, []string{"gw-02", "sensor-01"}},
		{`tags.region!="sh"`, without("gw-02", "sensor-01")},
		{`tags.region:*`, []string{"gw-02", "sensor-01", "sensor-02"}},
		{`NOT tags.region:*`, []string{"gw-01", "sensorX4", "sensor_3"}},
		{`department="departments/` + f.orgA.String() + `"`, []string{"sensor-01"}},
		{`department!="departments/` + f.orgA.String() + `"`, without("sensor-01")},
		{`NOT department="departments/` + f.orgA.String() + `"`, without("sensor-01")},
		{`activate_time<` + future, without("gw-02")},
		{`NOT activate_time<` + future, []string{"gw-02"}},
		{`activate_time>"` + testNow.Add(30*time.Minute).Format(time.RFC3339) + `"`, []string{"sensor-02"}},
		{`create_time<` + future, all},
		{`create_time>` + future, nil},
		{`name="devices/` + f.byName["gw-01"].ID.String() + `"`, []string{"gw-01"}},
		{`name!="devices/` + f.byName["gw-01"].ID.String() + `"`, without("gw-01")},
		{`group="deviceGroups/` + f.gStatic.String() + `"`, []string{"sensor-01", "sensor-02"}},
		{`NOT group="deviceGroups/` + f.gStatic.String() + `"`, without("sensor-01", "sensor-02")},
		{`group="deviceGroups/` + f.gDynamic.String() + `"`, []string{"gw-02", "sensor-01"}},
		{
			`group="deviceGroups/` + f.gDynamic.String() + `" AND group="deviceGroups/` + f.gStatic.String() + `"`,
			[]string{"sensor-01"},
		},
		{`product_key="KEY1aaaa" AND tags.region="sh" AND state=STATE_ONLINE`, []string{"sensor-01"}},
		// AIP-160：OR 高于 AND，即 (online OR sleeping) AND tags.region:*
		{`state=STATE_ONLINE OR state=STATE_SLEEPING AND tags.region:*`, []string{"sensor-01"}},
		{`(state=STATE_ONLINE OR state=STATE_SLEEPING) AND NOT tags.region:*`, []string{"gw-01"}},
	}
	everything := authz.ScopeFilter{TenantID: f.tenant.String(), Unrestricted: true}
	for _, tt := range tests {
		got, err := e.list(t, f.tenant, tt.src, everything)
		require.NoError(t, err, tt.src)
		assert.Equal(t, tt.want, got, tt.src)
	}

	// 数据范围与 DSL 取交集：本部门范围只看到部门 A 的设备，DSL 不能放宽
	orgScope := authz.ScopeFilter{TenantID: f.tenant.String(), OrgIDs: []string{f.orgA.String()}}
	got, err := e.list(t, f.tenant, `tags.region:*`, orgScope)
	require.NoError(t, err)
	assert.Equal(t, []string{"sensor-01"}, got)
	got, err = e.list(t, f.tenant, `department!="departments/`+f.orgA.String()+`"`, orgScope)
	require.NoError(t, err)
	assert.Empty(t, got)

	// 引用已删除的分组：group_not_found
	e.exec(t, `UPDATE device_group SET deleted_at = now(), member_count = 0 WHERE id = $1`, f.gStatic)
	_, err = e.list(t, f.tenant, `group="deviceGroups/`+f.gStatic.String()+`"`, everything)
	var de *dsl.Error
	require.ErrorAs(t, err, &de)
	assert.Equal(t, biz.RuleGroupNotFound, de.Rule)
}

// TestDeviceListPagingAndCount 覆盖键集分页（降序与升序、skip 为游标之后的偏移、页之间不重叠）、连接状态的取列与截断计数。
func TestDeviceListPagingAndCount(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	devices := make([]*biz.Device, 0, 7)
	for i := range 7 {
		devices = append(devices, e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", fmt.Sprintf("dev-%04d", i)))...)
	}
	e.connect(t, devices[3], "sleeping", testNow)
	scope := authz.ScopeFilter{TenantID: tenant.String(), Unrestricted: true}
	page := func(q biz.DeviceQuery) []*biz.Device {
		var out []*biz.Device
		require.NoError(t, e.tx.InSnapshot(t.Context(), tenant, func(ctx context.Context) error {
			var err error
			out, err = e.query.ListDevices(ctx, tenant, q)
			return err
		}))
		return out
	}
	var seen []string
	var after *biz.DeviceCursor
	for {
		rows := page(biz.DeviceQuery{Scope: scope, After: after, Limit: 3})
		for _, d := range rows {
			seen = append(seen, d.Name)
			if d.ID == devices[3].ID {
				require.NotNil(t, d.Connectivity)
				assert.Equal(t, biz.ConnSleeping, d.Connectivity.State)
				assert.Equal(t, biz.StateSleeping, d.State())
			}
		}
		if len(rows) < 3 {
			break
		}
		last := rows[len(rows)-1]
		after = &biz.DeviceCursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}
	assert.Equal(t, []string{"dev-0006", "dev-0005", "dev-0004", "dev-0003", "dev-0002", "dev-0001", "dev-0000"}, seen,
		"按 create_time 降序，页之间不重叠")
	asc := page(biz.DeviceQuery{Scope: scope, Ascending: true, Offset: 2, Limit: 2})
	assert.Equal(t, []string{"dev-0002", "dev-0003"}, []string{asc[0].Name, asc[1].Name}, "skip 为偏移")
	first := asc[0]
	afterAsc := page(biz.DeviceQuery{
		Scope: scope, Ascending: true, Limit: 10,
		After: &biz.DeviceCursor{CreatedAt: first.CreatedAt, ID: first.ID},
	})
	assert.Len(t, afterAsc, 4)

	var n int64
	require.NoError(t, e.tx.InSnapshot(t.Context(), tenant, func(ctx context.Context) error {
		var err error
		n, err = e.query.CountDevices(ctx, tenant, nil, scope, 5)
		return err
	}))
	assert.Equal(t, int64(6), n, "最多数到上限 + 1，表示截断")
}

// TestQueryPoolStatementTimeout 覆盖查询池的语句超时：超过 query.statement_timeout 返回 TIMEOUT（SQLSTATE 57014）。
func TestQueryPoolStatementTimeout(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"))
	e.exec(t, `INSERT INTO device (id, tenant_id, product_id, product_key, name, tags, secret_cipher, key_version,
created_by, updated_by) SELECT gen_random_uuid(), $1, $2, 'a1B2c3D4e5F', 'bulk-' || g, jsonb_build_object('k', g::text),
'\x00', 1, 's', 's' FROM generate_series(1, 200000) g`, tenant, product)
	qtx := data.NewQueryTransactor(e.data, time.Millisecond)
	parsed, err := biz.ParseDeviceFilter(`tags.k!="1" AND display_name="x*"`)
	require.NoError(t, err)
	err = qtx.InSnapshot(t.Context(), tenant, func(ctx context.Context) error {
		_, err := e.query.CountDevices(ctx, tenant, &biz.DeviceFilter{Expr: parsed},
			authz.ScopeFilter{TenantID: tenant.String(), Unrestricted: true}, biz.MaxCountedDevices)
		return err
	})
	assert.Equal(t, errorx.ReasonTimeout, errorx.ReasonOf(err))
}

func TestCountProductDevices(t *testing.T) {
	e := newDeviceEnv(t)
	tenant, product := idgen.New(), idgen.New()
	devices := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "dev-0001"),
		newDevice(tenant, product, "a1B2c3D4e5F", "dev-0002"), newDevice(tenant, product, "a1B2c3D4e5F", "dev-0003"))
	e.insert(t, newDevice(tenant, idgen.New(), "b2C3d4E5f6G", "dev-0001"))
	e.insert(t, newDevice(idgen.New(), product, "a1B2c3D4e5F", "dev-0009"))
	e.exec(t, `UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL WHERE id = $1`,
		devices[0].ID)
	counter := data.NewProductDeviceCounter(e.data)
	count := func(tenant, product uuid.UUID) int64 {
		var n int64
		require.NoError(t, e.tx.InReadOnly(t.Context(), tenant, func(ctx context.Context) error {
			var err error
			n, err = counter.CountProductDevices(ctx, tenant, product)
			return err
		}))
		return n
	}
	assert.Equal(t, int64(2), count(tenant, product), "只计未删除的设备，不含他产品与他租户")
	assert.Zero(t, count(tenant, idgen.New()), "产品不存在为 0")
	_, err := counter.CountProductDevices(t.Context(), tenant, product)
	require.Error(t, err, "事务外调用")
}

// TestOnlineCountSnapshot 在读出一页和计数之间由独立事务提交离线事件，两次读取应在同一快照内。
func TestOnlineCountSnapshot(t *testing.T) {
	e := newDeviceEnv(t)
	tenant := idgen.New()
	dev := newDevice(tenant, idgen.New(), "a1B2c3D4e5F", "dev-snapshot")
	e.insert(t, dev)
	e.connect(t, dev, "online", testNow)
	scope := authz.ScopeFilter{TenantID: tenant.String(), Unrestricted: true}
	src := "state=STATE_ONLINE"
	parsed, err := biz.ParseDeviceFilter(src)
	require.NoError(t, err)
	tx := data.NewQueryTransactor(e.data, 3*time.Second)
	require.NoError(t, tx.InSnapshot(t.Context(), tenant, func(ctx context.Context) error {
		filter, err := biz.ResolveDeviceFilter(ctx, e.refs, tenant, parsed)
		if err != nil {
			return err
		}
		list, err := e.query.ListDevices(ctx, tenant, biz.DeviceQuery{Filter: filter, Scope: scope, Limit: 10})
		if err != nil {
			return err
		}
		assert.Len(t, list, 1)
		_, err = e.admin.Exec(ctx, "UPDATE device_connectivity SET state = 'offline' WHERE tenant_id = $1 AND device_id = $2",
			tenant, dev.ID)
		if err != nil {
			return err
		}
		n, err := e.query.CountDevices(ctx, tenant, filter, scope, biz.MaxCountedDevices)
		assert.Equal(t, int64(len(list)), n)
		return err
	}))
	after, err := e.list(t, tenant, src, scope)
	require.NoError(t, err)
	assert.Empty(t, after, "新快照已能看到离线结果")
}
