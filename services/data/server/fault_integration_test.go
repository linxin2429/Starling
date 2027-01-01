//go:build integration

package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

const (
	tdGauge      = "iot_data_tdengine_circuit_state"
	pgGauge      = "iot_data_schema_request_circuit_open"
	valkeyGauge  = "iot_data_valkey_circuit_open"
	productGauge = "iot_data_product_circuit_open"
)

func (u *runningUnit) waitGauge(t *testing.T, name string, target float64) {
	t.Helper()
	u.waitGaugeWithin(t, name, target, 20*time.Second)
}

func (u *runningUnit) waitGaugeWithin(t *testing.T, name string, target float64, timeout time.Duration) {
	t.Helper()
	require.EventuallyWithT(t, func(tt *assert.CollectT) {
		metrics, err := u.app.Metrics().Gather()
		require.NoError(tt, err)
		for _, family := range metrics {
			if family.GetName() == name {
				require.Len(tt, family.GetMetric(), 1)
				assert.Equal(tt, target, family.GetMetric()[0].GetGauge().GetValue(), name)
				return
			}
		}
		assert.Fail(tt, "未找到指标", name)
	}, timeout, 100*time.Millisecond)
}

func (r *writerRig) execTD(t *testing.T, sql string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	code, _, err := r.node.Container.Exec(ctx, []string{"sh", "-ec", sql})
	require.NoError(t, err)
	require.Zero(t, code)
}

func (r *writerRig) freezeAdapter(t *testing.T) func() {
	t.Helper()
	r.execTD(t, "kill -STOP $(pidof taosadapter)")
	resume := sync.OnceFunc(func() { r.execTD(t, "kill -CONT $(pidof taosadapter)") })
	t.Cleanup(resume)
	return resume
}

func (r *writerRig) latest(t *testing.T, want int64, complete bool) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, err := r.live.Get(t.Context(), r.tenant, r.device, nil)
		require.NoError(c, err)
		assert.Equal(c, complete, s.Complete)
		assert.Equal(c, want, s.Values["rpm"].Value.GetIntValue())
	}, 15*time.Second, 100*time.Millisecond)
}

func (r *writerRig) stable() string {
	return schema.ProductTable("iot_d30", schema.Key{TenantID: r.tenant, ProductID: r.product}).Stable
}

// noRedelivery 在故障期间跟踪 consumer sequence。即使反复恢复再熔断，原投递也只能在本地续期和重试。
func (r *writerRig) noRedelivery(t *testing.T, durable string, duration time.Duration, probes ...func()) {
	t.Helper()
	ctx := t.Context()
	c, err := r.conn.JetStream().Consumer(ctx, mq.EventsStreamNames(1)[0], durable)
	require.NoError(t, err)
	seq := func() uint64 {
		info, err := c.Info(ctx)
		require.NoError(t, err)
		return info.Delivered.Consumer
	}
	start := seq()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	end := time.NewTimer(duration)
	defer end.Stop()
	for {
		select {
		case <-tick.C:
			for _, probe := range probes {
				probe()
			}
			require.Equal(t, start, seq(), durable)
			require.Empty(t, r.deadLetters(t))
		case <-end.C:
			require.Equal(t, start, seq(), durable)
			t.Logf("%s 的投递序号 %d 在 %s 故障中未增长", durable, start, duration)
			return
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func (r *writerRig) coldStart(t *testing.T, nw *testcontainers.DockerNetwork) {
	t.Helper()
	resume := r.stoppedAdapter(t, nw)
	u := r.run(t, "cold-start", conf.UnitWriter)
	u.waitGauge(t, tdGauge, 2)
	require.Eventually(t, func() bool {
		_, err := r.conn.JetStream().Consumer(t.Context(), mq.EventsStreamNames(1)[0], service.WriterTD)
		_, live := r.conn.JetStream().Consumer(t.Context(), mq.EventsStreamNames(1)[0], service.WriterLatest)
		return err == nil && live == nil && u.app.Health().Readiness(t.Context()).Up()
	}, 10*time.Second, 100*time.Millisecond)
	at := time.Now().Truncate(time.Millisecond)
	ack := r.send(t, r.property(at, rpm(1)))
	r.acked(t, ack, service.WriterLatest)
	r.latest(t, 1, false)
	floor, err := r.conn.ConsumerAckFloor(t.Context(), ack.Stream, service.WriterTD)
	require.NoError(t, err)
	require.Less(t, floor, ack.Sequence)
	resume()
	r.ready(t)
	r.acked(t, ack, service.WriterTD)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
	// TDengine 恢复读取后，需要真实成功的三个写入批次才能回到关闭状态。
	for i := range 3 {
		a := r.send(t, r.property(at.Add(time.Duration(i+1)*time.Millisecond), rpm(2)))
		r.acked(t, a, service.WriterTD, service.WriterLatest)
	}
	u.waitGauge(t, tdGauge, 0)
	r.latest(t, 2, true)
}

func (r *writerRig) frozenCommand(t *testing.T) {
	t.Helper()
	u := r.run(t, "frozen-command", conf.UnitWriter)
	r.ready(t)
	r.ensureModel(t, 1)
	resume := r.freezeAdapter(t)
	mid, at := idgen.New(), time.Now().UTC().Truncate(time.Millisecond)
	cmd := r.sendCommand(t, mid, at, 2)
	u.waitGauge(t, tdGauge, 2)
	r.products.version.Store(2)
	tsl := r.publishModel(t, 2)
	wide := r.send(t, r.property(at, rpm(3), textPoint("wider-than-eight")))
	r.acked(t, wide, service.WriterLatest)
	r.latest(t, 3, false)
	r.noRedelivery(t, service.WriterCommand, time.Second)
	resume()
	r.acked(t, cmd, service.WriterCommand)
	r.acked(t, tsl, service.DomainTSL)
	r.acked(t, wide, service.WriterTD)
	r.command(t, mid, at, 1, 1, 2)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
	r.ensureModel(t, 2)
}

func (r *writerRig) valkeyPressure(t *testing.T, duration time.Duration) {
	t.Helper()
	u := r.run(t, "valkey-pressure", conf.UnitWriter)
	r.ready(t)
	r.ensureModel(t, 1)
	require.NoError(t, r.kv.ConfigSet(t.Context(), "maxmemory-policy", "noeviction").Err())
	require.NoError(t, r.kv.ConfigSet(t.Context(), "maxmemory", "1").Err())
	release := sync.OnceFunc(func() {
		assert.NoError(t, r.kv.ConfigSet(context.Background(), "maxmemory", "0").Err())
	})
	t.Cleanup(release)
	require.NoError(t, r.kv.Ping(t.Context()).Err())
	require.ErrorContains(t, r.kv.Set(t.Context(), "oom-test", "x", time.Second).Err(), "OOM")
	ack := r.send(t, r.property(time.Now(), rpm(4)))
	u.waitGauge(t, valkeyGauge, 1)
	r.acked(t, ack, service.WriterTD)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
	r.noRedelivery(t, service.WriterLatest, duration)
	release()
	u.waitGauge(t, valkeyGauge, 0)
	r.acked(t, ack, service.WriterLatest)
	r.latest(t, 4, true)
}

// keepPGOffline 仅阻断本用例独占的 data 数据库，保留独立管理连接用于恢复。
func (r *writerRig) keepPGOffline(t *testing.T) func() {
	t.Helper()
	admin, err := pgx.Connect(t.Context(), r.pgAdminDSN)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, admin.Close(context.Background())) })
	db := r.pg.Database.Name
	alter := "ALTER DATABASE " + pgx.Identifier{db}.Sanitize() + " ALLOW_CONNECTIONS "
	_, err = admin.Exec(t.Context(), alter+"false")
	require.NoError(t, err)
	enable := sync.OnceFunc(func() {
		_, err := admin.Exec(context.Background(), alter+"true")
		assert.NoError(t, err)
	})
	t.Cleanup(enable)
	_, err = admin.Exec(t.Context(), "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1", db)
	require.NoError(t, err)
	return enable
}

func (r *writerRig) pgCompensation(t *testing.T, duration time.Duration) {
	t.Helper()
	u := r.run(t, "pg-unavailable", conf.UnitWriter)
	r.ready(t)
	r.ensureModel(t, 1)
	recoverPG := r.keepPGOffline(t)
	// 跳过第二版发布通知，强制行写入走 schema_request 补偿，而缓存仍可命中档位。
	r.products.version.Store(2)
	ack := r.send(t, r.property(time.Now(), rpm(5), textPoint("requires-compensation")))
	r.acked(t, ack, service.WriterLatest)
	u.waitGauge(t, pgGauge, 1)
	r.noRedelivery(t, service.WriterTD, duration)
	recoverPG()
	u.waitGauge(t, pgGauge, 0)
	r.acked(t, ack, service.WriterTD)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
}

func (r *writerRig) productUnavailable(t *testing.T, duration time.Duration) {
	t.Helper()
	u := r.run(t, "product-unavailable", conf.UnitWriter)
	r.ready(t)
	r.ensureModel(t, 1)
	u.stop()
	r.products.down.Store(true)
	t.Cleanup(func() { r.products.down.Store(false) })
	u = r.run(t, "product-restart", conf.UnitWriter)
	ack := r.send(t, r.property(time.Now(), rpm(6)))
	r.acked(t, ack, service.WriterLatest)
	u.waitGauge(t, productGauge, 1)
	r.latest(t, 6, false)
	r.noRedelivery(t, service.WriterTD, duration)
	r.products.down.Store(false)
	// 长故障会退避至每 30 秒探测一次，需要连续三次成功。保留完整生产退避上限。
	c := r.cfg.Writer.ProductBreaker
	start := time.Now()
	u.waitGaugeWithin(t, productGauge, 0, time.Duration(c.Successes)*c.ProbeMaxInterval+20*time.Second)
	t.Logf("产品服务恢复至熔断关闭耗时 %s", time.Since(start))
	r.acked(t, ack, service.WriterTD)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
	b := r.send(t, r.property(time.Now().Add(time.Millisecond), rpm(7)))
	r.acked(t, b, service.WriterTD, service.WriterLatest)
	r.latest(t, 7, true)
}

func recoveryTests(t *testing.T, long bool) {
	t.Helper()
	duration := time.Second
	if long {
		duration = 5 * time.Minute
	}
	nw, err := network.New(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, nw.Remove(context.Background())) })
	r := newWriterRig(t, pkgtest.WithTDengineDataTmpfs(2176), pkgtest.WithTDengineNetwork(nw, "tdengine"))
	if long {
		r.cfg.Writer.ProductBreaker.ProbeInterval = conf.DefaultConfig().Writer.ProductBreaker.ProbeInterval
	}
	r.cfg.TDengine.Breaker.Failures = 1
	r.cfg.Writer.ProductBreaker.Failures = 1
	r.cfg.Writer.SchemaBreaker.Failures = 1
	r.cfg.Latest.Breaker.Failures = 1
	r.cfg.TDengine.WriteRetries = 0
	for _, tc := range []struct {
		name string
		run  func(*testing.T, time.Duration)
	}{
		{"cold", func(t *testing.T, _ time.Duration) { r.coldStart(t, nw) }},
		{"command", func(t *testing.T, _ time.Duration) { r.frozenCommand(t) }},
		{"valkey", r.valkeyPressure},
		{"valkey-stop", r.stoppedValkey},
		{"valkey-pause", func(t *testing.T, _ time.Duration) { r.pausedValkey(t) }},
		{"postgres", r.pgCompensation},
		{"product", r.productUnavailable},
		{"disk", r.diskPressure},
	} {
		ok := t.Run(tc.name, func(t *testing.T) {
			r.device, r.product = idgen.New(), idgen.New()
			r.products.version.Store(1)
			tc.run(t, duration)
			require.Empty(t, r.deadLetters(t))
		})
		if !ok {
			// 前一场景的在途消息会影响后续 AckFloor，先清理整组独占依赖。
			t.FailNow()
		}
	}
}

func TestWriterRecovery(t *testing.T) {
	t.Parallel()
	recoveryTests(t, false)
}

// pausedValkey 暂停测试实例的所有请求，模拟客户端保持 TCP 连接但服务器无法响应。
func (r *writerRig) pausedValkey(t *testing.T) {
	t.Helper()
	original := r.cfg.Cache
	r.cfg.Cache.ReadTimeout = 500 * time.Millisecond
	r.cfg.Cache.MaxRetries = -1
	u := r.run(t, "valkey-stalled", conf.UnitWriter)
	r.cfg.Cache = original
	r.ready(t)
	r.ensureModel(t, 1)
	// 暂停期间连接本身也可能阻塞，交给服务端计时恢复，不依赖同一连接上的 UNPAUSE。
	require.NoError(t, r.kv.Do(t.Context(), "CLIENT", "PAUSE", 8000, "ALL").Err())
	ack := r.send(t, r.property(time.Now(), rpm(44)))
	u.waitGauge(t, valkeyGauge, 1)
	r.acked(t, ack, service.WriterTD)
	r.noRedelivery(t, service.WriterLatest, time.Second)
	u.waitGauge(t, valkeyGauge, 0)
	r.acked(t, ack, service.WriterLatest)
	r.latest(t, 44, true)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
}
