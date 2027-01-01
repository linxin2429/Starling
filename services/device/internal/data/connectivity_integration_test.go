//go:build integration

package data_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// 状态落库仓储的集成测试（设计第 5.3、6.6 节，G4）：合并 UPSERT 与 biz 合并规则在全部组合上一致、并发乱序写入得到确定结果、
// 激活时间与合并结果解耦且不改变 revision、状态事件与删除设备的串行化。

// connectivityEnv 在设备仓储环境上加上状态落库用例（真实仓储与业务池事务）。
type connectivityEnv struct {
	*deviceEnv
	conn *data.ConnectivityRepo
	uc   *biz.ConnectivityUsecase
}

func newConnectivityEnv(t *testing.T) *connectivityEnv {
	t.Helper()
	e := newDeviceEnv(t)
	metrics, err := data.NewConnectivityMetrics(nil)
	require.NoError(t, err)
	repo := data.NewConnectivityRepo(e.data)
	return &connectivityEnv{deviceEnv: e, conn: repo, uc: biz.NewConnectivityUsecase(biz.ConnectivityDeps{
		Tx: e.tx, Repo: repo, Metrics: metrics,
	})}
}

// apply 处理只有一条事件的批。
func (e *connectivityEnv) apply(ctx context.Context, ev biz.StatusEvent) (string, error) {
	got, err := e.uc.Apply(ctx, ev.TenantID, []biz.StatusEvent{ev})
	if err != nil {
		return "", err
	}
	return got[0], nil
}

// merge 在已有事务内写入一条连接状态，返回是否生效。
func (e *connectivityEnv) merge(ctx context.Context, ev biz.StatusEvent) (bool, error) {
	applied, err := e.conn.MergeConnectivity(ctx, ev.TenantID, []biz.StatusEvent{ev})
	return len(applied) == 1, err
}

// connRow 是超级用户读取的连接状态行。
type connRow struct {
	State  string
	Epoch  int64
	Reason string
	Exists bool
}

func (e *connectivityEnv) connRow(t *testing.T, deviceID uuid.UUID) connRow {
	t.Helper()
	var r connRow
	err := e.admin.QueryRow(t.Context(), `SELECT state, epoch, reason, true FROM device_connectivity WHERE device_id = $1`,
		deviceID).Scan(&r.State, &r.Epoch, &r.Reason, &r.Exists)
	if err != nil {
		require.ErrorContains(t, err, "no rows")
	}
	return r
}

// deviceFacts 读取设备的激活时间、revision 与 updated_at。
func (e *connectivityEnv) deviceFacts(t *testing.T, deviceID uuid.UUID) (*time.Time, int64, time.Time) {
	t.Helper()
	var (
		activate *time.Time
		revision int64
		updated  time.Time
	)
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT activate_time, revision, updated_at FROM device WHERE id = $1`,
		deviceID).Scan(&activate, &revision, &updated))
	return activate, revision, updated
}

func statusOf(d *biz.Device, state biz.ConnState, epoch int64, at time.Time) biz.StatusEvent {
	return biz.StatusEvent{
		TenantID: d.TenantID, DeviceID: d.ID, State: state, Epoch: epoch, Reason: string(state) + "-reason",
		Protocol: "mqtt", EventTime: at,
	}
}

// TestConnectivityMergeMatrix 在真实库上对照合并规则：已存 (5, s1) × 事件 (4/5/6, s2) 的全部组合，UPSERT 是否生效与
// biz.StatusSupersedes 一致，最终行为生效者。
func TestConnectivityMergeMatrix(t *testing.T) {
	e := newConnectivityEnv(t)
	tenant, product := idgen.New(), idgen.New()
	states := []biz.ConnState{biz.ConnOnline, biz.ConnSleeping, biz.ConnOffline}
	for _, stored := range states {
		for _, incoming := range states {
			for _, epoch := range []int64{4, 5, 6} {
				name := fmt.Sprintf("%s@5_%s@%d", stored, incoming, epoch)
				t.Run(name, func(t *testing.T) {
					d := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "m-"+idgen.Compact(idgen.New())[:20]))[0]
					first := statusOf(d, stored, 5, testNow)
					next := statusOf(d, incoming, epoch, testNow.Add(time.Second))
					var applied [2]bool
					require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
						var err error
						if applied[0], err = e.merge(ctx, first); err != nil {
							return err
						}
						applied[1], err = e.merge(ctx, next)
						return err
					}))
					assert.True(t, applied[0], "没有行时插入")
					want := biz.StatusSupersedes(5, stored, epoch, incoming)
					assert.Equal(t, want, applied[1])
					expect := first
					if want {
						expect = next
					}
					row := connRow{State: string(expect.State), Epoch: expect.Epoch, Reason: expect.Reason, Exists: true}
					assert.Equal(t, row, e.connRow(t, d.ID))
				})
			}
		}
	}
}

// TestConnectivityConcurrentOutOfOrder 覆盖同一设备的状态事件乱序并发写入（各自一个事务）：最终状态为最大 epoch、同 epoch
// 内秩最大者，激活时间为最早的事件时间，重复投递不影响结果（G4 的并发用例）。
func TestConnectivityConcurrentOutOfOrder(t *testing.T) {
	e := newConnectivityEnv(t)
	tenant, product := idgen.New(), idgen.New()
	for round := range 5 {
		d := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", fmt.Sprintf("race-%04d", round)))[0]
		var events []biz.StatusEvent
		i := 0
		for epoch := int64(1); epoch <= 3; epoch++ {
			for _, s := range []biz.ConnState{biz.ConnOnline, biz.ConnSleeping, biz.ConnOffline} {
				events = append(events, statusOf(d, s, epoch, testNow.Add(time.Duration(i)*time.Second)))
				i++
			}
		}
		events = append(events, events...) // 每条重投一次
		rand.Shuffle(len(events), func(a, b int) { events[a], events[b] = events[b], events[a] })
		var wg sync.WaitGroup
		errs := make(chan error, len(events))
		for _, ev := range events {
			wg.Go(func() {
				_, err := e.apply(context.Background(), ev)
				errs <- err
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
		row := e.connRow(t, d.ID)
		assert.Equal(t, "offline", row.State, "round %d", round)
		assert.Equal(t, int64(3), row.Epoch)
		activate, revision, _ := e.deviceFacts(t, d.ID)
		require.NotNil(t, activate)
		assert.True(t, testNow.Equal(*activate), "激活时间为最早的事件时间：%s", activate)
		assert.Equal(t, int64(1), revision, "状态写入不改变 revision")
	}
}

// TestConnectivityConcurrentBatches 覆盖多个大批次并发写入相同的一组设备：各批按不同顺序包含这些设备，不发生死锁，
// 每台设备的最终状态与激活时间与逐条处理相同，不存在的设备不影响同批的其他设备。
func TestConnectivityConcurrentBatches(t *testing.T) {
	e := newConnectivityEnv(t)
	tenant, product := idgen.New(), idgen.New()
	devices := make([]*biz.Device, 20)
	for i := range devices {
		devices[i] = e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", fmt.Sprintf("batch-%04d", i)))[0]
	}
	missing := &biz.Device{TenantID: tenant, ID: idgen.New()}
	var events []biz.StatusEvent
	for i, d := range append(slices.Clone(devices), missing) {
		for epoch := int64(1); epoch <= 4; epoch++ {
			at := testNow.Add(time.Duration(epoch)*time.Minute + time.Duration(i)*time.Second)
			events = append(events, statusOf(d, biz.ConnOnline, epoch, at), statusOf(d, biz.ConnOffline, epoch, at.Add(time.Second)))
		}
	}
	events = append(events, events...) // 每条重投一次
	rand.Shuffle(len(events), func(a, b int) { events[a], events[b] = events[b], events[a] })
	var wg sync.WaitGroup
	errs := make(chan error, len(events))
	for batch := range slices.Chunk(events, 40) {
		wg.Go(func() {
			got, err := e.uc.Apply(context.Background(), tenant, batch)
			for i, ev := range batch {
				if err == nil && (ev.DeviceID == missing.ID) != (got[i] == biz.StatusIgnored) {
					err = fmt.Errorf("设备 %s 的结果为 %s", ev.DeviceID, got[i])
				}
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	for i, d := range devices {
		assert.Equal(t, connRow{State: "offline", Epoch: 4, Reason: "offline-reason", Exists: true}, e.connRow(t, d.ID))
		activate, revision, _ := e.deviceFacts(t, d.ID)
		require.NotNil(t, activate)
		assert.True(t, testNow.Add(time.Minute+time.Duration(i)*time.Second).Equal(*activate))
		assert.Equal(t, int64(1), revision)
	}
	assert.False(t, e.connRow(t, missing.ID).Exists)
}

// TestActivateTimeDecoupled 覆盖激活时间与合并结果解耦（第 5.3 节）：同 epoch 的 OFFLINE 先到、ONLINE 后到时状态为离线、
// 激活时间非空；更早的事件使激活时间提前，更晚的事件不推后；状态更新不改变 revision 与 updated_at（etag 不变）。
func TestActivateTimeDecoupled(t *testing.T) {
	e := newConnectivityEnv(t)
	d := e.insert(t, newDevice(idgen.New(), idgen.New(), "a1B2c3D4e5F", "dev-0001"))[0]
	_, revision0, updated0 := e.deviceFacts(t, d.ID)
	steps := []struct {
		ev           biz.StatusEvent
		wantResult   string
		wantState    string
		wantActivate time.Time
	}{
		{statusOf(d, biz.ConnOffline, 1, testNow), biz.StatusApplied, "offline", testNow},
		{statusOf(d, biz.ConnOnline, 1, testNow.Add(-time.Minute)), biz.StatusStale, "offline", testNow.Add(-time.Minute)},
		{statusOf(d, biz.ConnOnline, 2, testNow.Add(time.Hour)), biz.StatusApplied, "online", testNow.Add(-time.Minute)},
		{statusOf(d, biz.ConnOnline, 2, testNow.Add(time.Hour)), biz.StatusStale, "online", testNow.Add(-time.Minute)},
	}
	for i, s := range steps {
		got, err := e.apply(t.Context(), s.ev)
		require.NoError(t, err)
		assert.Equal(t, s.wantResult, got, "step %d", i)
		assert.Equal(t, s.wantState, e.connRow(t, d.ID).State, "step %d", i)
		activate, revision, updated := e.deviceFacts(t, d.ID)
		require.NotNil(t, activate, "step %d", i)
		assert.True(t, s.wantActivate.Equal(*activate), "step %d 激活时间 %s", i, activate)
		assert.Equal(t, revision0, revision, "etag 不变")
		assert.True(t, updated0.Equal(updated), "updated_at 不变")
	}
	dev, err := e.get(t, d.TenantID, d.ID)
	require.NoError(t, err)
	assert.Equal(t, biz.StateOnline, dev.State())
	require.NotNil(t, dev.Connectivity)
	assert.Equal(t, "mqtt", dev.Connectivity.Protocol)

	got, err := e.apply(t.Context(), statusOf(&biz.Device{TenantID: d.TenantID, ID: idgen.New()}, biz.ConnOnline, 1,
		testNow))
	require.NoError(t, err)
	assert.Equal(t, biz.StatusIgnored, got, "设备不存在")
}

// TestStatusCrossTenant 覆盖租户隔离：消息头与消息体一致地声明租户 B、却携带租户 A 的设备 ID 的状态事件，在 B 的事务内
// 找不到该设备（tenant_id 条件 + RLS），计为 ignored，不给 A 的设备写连接状态行与激活时间。
func TestStatusCrossTenant(t *testing.T) {
	e := newConnectivityEnv(t)
	tenantA, tenantB, product := idgen.New(), idgen.New(), idgen.New()
	d := e.insert(t, newDevice(tenantA, product, "a1B2c3D4e5F", "victim-01"))[0]
	_, revision, updated := e.deviceFacts(t, d.ID)

	ev := statusOf(d, biz.ConnOnline, 1, testNow)
	ev.TenantID = tenantB
	got, err := e.apply(t.Context(), ev)
	require.NoError(t, err)
	assert.Equal(t, biz.StatusIgnored, got)
	assert.False(t, e.connRow(t, d.ID).Exists, "不给他租户的设备写连接状态行")
	activate, rev, upd := e.deviceFacts(t, d.ID)
	assert.Nil(t, activate, "不给他租户的设备写激活时间")
	assert.Equal(t, revision, rev)
	assert.True(t, updated.Equal(upd))
}

// waitForLockWait 等待测试库中恰好有 n 个会话在等锁。
func (e *deviceEnv) waitForLockWait(t *testing.T, n int, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := e.admin.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND
wait_event_type = 'Lock'`, e.db.Database.Name).Scan(&waiting)
		return err == nil && waiting == n
	}, 10*time.Second, 20*time.Millisecond, msg)
}

// TestStatusSerializesWithDelete 覆盖状态事件与删除设备的两种到达顺序（第 6.1、6.6 节）：删除先持有设备行时状态事件等锁，
// 提交后得到 0 行（ignored），不留下连接状态行、不写激活时间；状态事件先持有 FOR KEY SHARE 时删除等锁，随后删除连接状态行。
func TestStatusSerializesWithDelete(t *testing.T) {
	e := newConnectivityEnv(t)
	tenant, product := idgen.New(), idgen.New()

	t.Run("delete_first", func(t *testing.T) {
		d := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "del-first"))[0]
		locked, release := make(chan struct{}), make(chan struct{})
		deleted := make(chan error, 1)
		go func() {
			deleted <- e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
				if _, err := e.repo.GetDevice(ctx, tenant, d.ID, biz.LockUpdate); err != nil {
					return err
				}
				if _, err := e.repo.SoftDeleteDevice(ctx, tenant, d.ID); err != nil {
					return err
				}
				close(locked)
				<-release
				return nil
			})
		}()
		<-locked
		result := make(chan string, 1)
		go func() {
			got, err := e.apply(context.Background(), statusOf(d, biz.ConnOnline, 1, testNow))
			if err != nil {
				got = err.Error()
			}
			result <- got
		}()
		e.waitForLockWait(t, 1, "状态事件等待删除事务")
		close(release)
		require.NoError(t, <-deleted)
		assert.Equal(t, biz.StatusIgnored, <-result)
		assert.False(t, e.connRow(t, d.ID).Exists, "不留下连接状态行")
		activate, _, _ := e.deviceFacts(t, d.ID)
		assert.Nil(t, activate, "激活时间不写到已删除的设备上")
	})

	t.Run("status_first", func(t *testing.T) {
		d := e.insert(t, newDevice(tenant, product, "a1B2c3D4e5F", "status-first"))[0]
		locked, release := make(chan struct{}), make(chan struct{})
		applied := make(chan error, 1)
		go func() {
			applied <- e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
				if _, err := e.conn.LockDevices(ctx, tenant, []uuid.UUID{d.ID}, map[uuid.UUID]time.Time{d.ID: testNow}); err != nil {
					return err
				}
				if _, err := e.merge(ctx, statusOf(d, biz.ConnOnline, 1, testNow)); err != nil {
					return err
				}
				close(locked)
				<-release
				return nil
			})
		}()
		<-locked
		deleted := make(chan error, 1)
		go func() {
			deleted <- e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
				if _, err := e.repo.GetDevice(ctx, tenant, d.ID, biz.LockUpdate); err != nil {
					return err
				}
				_, err := e.repo.SoftDeleteDevice(ctx, tenant, d.ID)
				return err
			})
		}()
		e.waitForLockWait(t, 1, "删除等待状态事件的 FOR KEY SHARE")
		close(release)
		require.NoError(t, <-applied)
		require.NoError(t, <-deleted)
		assert.False(t, e.connRow(t, d.ID).Exists, "删除事务清理了状态事件写入的连接状态行")
	})
}
