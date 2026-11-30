//go:build integration

package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// appCleanupIT 是过期访问密钥清理组件的测试环境：独立测试库中的一个 standard 租户与一个应用。
type appCleanupIT struct {
	db     *testutil.DB
	data   *data.Data
	tx     *data.Transactor
	tenant uuid.UUID
	app    uuid.UUID
}

// insertKey 以仓储写入应用的一个密钥（expire 为 nil 表示长期有效），返回行 ID。
func (x *appCleanupIT) insertKey(t *testing.T, expire *time.Time) uuid.UUID {
	t.Helper()
	now := time.Now().UTC()
	ak, _ := data.NewCredentialGenerator().NewCredentials(x.tenant)
	k := &biz.AccessKey{
		ID: idgen.New(), TenantID: x.tenant, AppID: x.app, AccessKeyID: ak, SecretCipher: []byte("cipher"),
		KeyVersion: 1, ExpireAt: expire, CreatedAt: now, UpdatedAt: now, CreatedBy: "user:it", UpdatedBy: "user:it",
	}
	require.NoError(t, x.tx.InTx(t.Context(), x.tenant, func(ctx context.Context) error {
		return data.NewAccessKeyRepo(x.data).InsertAccessKey(ctx, k)
	}))
	return k.ID
}

// keyExists 判断密钥行是否仍存在。
func (x *appCleanupIT) keyExists(id uuid.UUID) (bool, error) {
	var n int64
	err := x.db.App.InTx(db.WithTenant(context.Background(), x.tenant.String()), func(ctx context.Context) error {
		return x.db.App.Conn(ctx).Raw(`SELECT count(id) FROM app_access_key WHERE tenant_id = ? AND id = ?`,
			x.tenant, id).Scan(&n).Error
	})
	return n > 0, err
}

// exists 与 keyExists 相同，出错时测试失败（只在测试 goroutine 中调用）。
func (x *appCleanupIT) exists(t *testing.T, id uuid.UUID) bool {
	t.Helper()
	ok, err := x.keyExists(id)
	require.NoError(t, err)
	return ok
}

// gone 返回 eventually 的条件：密钥已被删除（查询出错视为未满足，等待超时后失败）。
func (x *appCleanupIT) gone(id uuid.UUID) func() bool {
	return func() bool {
		ok, err := x.keyExists(id)
		return err == nil && !ok
	}
}

// TestAccessKeyCleanupComponent 以真实选主与可控时钟运行清理组件：当选后立即清理一次（只删过期超过 30 天的密钥），
// 等待周期时推进时钟再清理一次，ctx 取消后组件返回 nil。
func TestAccessKeyCleanupComponent(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	dd := data.New(d.App, clock.Real(), idgen.V7{})
	x := &appCleanupIT{
		db: d, data: dd, tx: data.NewTransactor(dd),
		tenant: d.CreateTenant(t, testutil.TenantSpec{Plan: "standard"}), app: idgen.New(),
	}
	now := time.Now().UTC()
	require.NoError(t, x.tx.InTx(t.Context(), x.tenant, func(ctx context.Context) error {
		return data.NewAppRepo(dd).InsertApp(ctx, &biz.App{
			ID: x.app, TenantID: x.tenant, DisplayName: "清理", State: biz.AppStateActive, OwnerUserID: idgen.New(),
			Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: "user:it", UpdatedBy: "user:it",
		})
	}))
	day := 24 * time.Hour
	expired31 := x.insertKey(t, timePtrIT(now.Add(-31*day)))
	expired1 := x.insertKey(t, timePtrIT(now.Add(-day)))
	forever := x.insertKey(t, nil)

	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	e, err := leader.New(t.Context(), js, leader.Config{Bucket: fmt.Sprintf("iam_akc_%d", seq.Add(1))},
		accessKeyCleanupLeader, "it-"+uuid.NewString()[:8])
	require.NoError(t, err)

	fake := clock.NewFake(now)
	m, err := newAppMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	cleaner := biz.NewAccessKeyCleaner(x.tx, data.NewTenantReader(dd), data.NewAccessKeyRepo(dd), m, fake)
	comp := accessKeyCleanupComponent(e, cleaner, fake, slog.New(slog.DiscardHandler), newTracing(nil))
	require.Equal(t, "access-key-cleanup", comp.Name())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- comp.Run(ctx) }()

	require.Eventually(t, x.gone(expired31), 30*time.Second, 50*time.Millisecond,
		"当选后立即清理过期超过 30 天的密钥")
	require.True(t, x.exists(t, expired1), "过期未满 30 天的密钥保留")
	require.True(t, x.exists(t, forever), "长期有效的密钥保留")

	require.Eventually(t, func() bool { return fake.Waiters() >= 1 }, 10*time.Second, 10*time.Millisecond,
		"清理循环在等待下一个周期")
	expired40 := x.insertKey(t, timePtrIT(now.Add(-40*day)))
	fake.Advance(time.Hour)
	require.Eventually(t, x.gone(expired40), 30*time.Second, 50*time.Millisecond,
		"推进一个周期后再次清理")
	require.True(t, x.exists(t, expired1))
	require.True(t, x.exists(t, forever))
	// 删除提交先于计数（遍历完全部租户才计入指标），且推进时钟后旧定时器已触发移除：
	// 重新出现等待者说明第二轮已整体结束，此时计数恰为 2（时钟不再推进，不会有第三轮）。
	require.Eventually(t, func() bool {
		return fake.Waiters() >= 1 && promtestutil.ToFloat64(m.expiredDeleted) == 2
	}, 10*time.Second, 10*time.Millisecond, "两轮清理共计入 2 个删除")
	require.InDelta(t, 2, promtestutil.ToFloat64(m.expiredDeleted), 0)

	cancel()
	var runErr error
	require.Eventually(t, func() bool {
		select {
		case runErr = <-done:
			return true
		default:
			return false
		}
	}, 10*time.Second, 10*time.Millisecond, "取消后组件返回")
	require.NoError(t, runErr)
}

// appITCleanupWiring 覆盖规格 8.4「装配」：/metrics 含 iot_iam_expired_access_keys_deleted_total；清理组件已随 iam serve
// 启动并参与选举（该实例的 leader bucket 中出现 key access-key-cleanup.iam）。
func appITCleanupWiring(t *testing.T, e *testEnv) {
	resp, err := http.Get("http://" + e.handle.AdminAddr() + "/metrics") //nolint:noctx // 测试
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, string(body), "\niot_iam_expired_access_keys_deleted_total ")

	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		kv, err := js.KeyValue(t.Context(), e.cfg.Leader.Bucket)
		if err != nil {
			return false
		}
		entry, err := kv.Get(t.Context(), "access-key-cleanup.iam")
		return err == nil && len(entry.Value()) > 0
	}, 30*time.Second, 50*time.Millisecond, "清理组件未在 leader bucket 中竞选")
	// 选主指标注册在 iam 的 /metrics 上（本环境只有这一个实例竞选，当选后出现该序列）
	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + e.handle.AdminAddr() + "/metrics") //nolint:noctx // 测试
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		return err == nil && strings.Contains(string(body), `iot_leader_is_leader{election="access-key-cleanup.iam"}`)
	}, 30*time.Second, 50*time.Millisecond, "/metrics 缺少选主指标")
}

// timePtrIT 返回 t 的指针。
func timePtrIT(t time.Time) *time.Time { return &t }
