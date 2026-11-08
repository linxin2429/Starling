package db

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// Open 不主动建连（MinConns 为 0），因此可以在单元测试中验证装配逻辑而不访问数据库。
func TestOpenLazyAndMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	d, err := Open(t.Context(), validConfig(), WithRegisterer(reg), WithTracerProvider(noop.NewTracerProvider()))
	require.NoError(t, err)
	t.Cleanup(d.Close)
	assert.Equal(t, "iot_device", d.Name(), "默认使用 DSN 中的数据库名")
	assert.NotNil(t, d.Pool())
	assert.Equal(t, "postgres:iot_device", d.Checker().Name())

	err = testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP iot_db_pool_max_conns 连接池上限。
# TYPE iot_db_pool_max_conns gauge
iot_db_pool_max_conns{pool="iot_device"} 20
# HELP iot_db_pool_total_conns 连接池当前连接总数（含建立中、空闲、借出）。
# TYPE iot_db_pool_total_conns gauge
iot_db_pool_total_conns{pool="iot_device"} 0
`), "iot_db_pool_max_conns", "iot_db_pool_total_conns")
	require.NoError(t, err)
	n, err := testutil.GatherAndCount(reg)
	require.NoError(t, err)
	assert.Equal(t, 15, n, "13 个连接池指标 + 已有样本的事务直方图与平台计数")

	// 同名连接池再次注册应报错并提示使用 WithName。
	_, err = Open(t.Context(), validConfig(), WithRegisterer(reg))
	require.ErrorContains(t, err, "WithName")
	d2, err := Open(t.Context(), validConfig(), WithRegisterer(reg), WithName("iot_device_platform"))
	require.NoError(t, err)
	d2.Close()
}

func TestOpenInvalidConfig(t *testing.T) {
	t.Parallel()
	_, err := Open(t.Context(), Config{})
	require.ErrorContains(t, err, "db.dsn 不能为空")
}

// failingRegisterer 在第 failAt 次（从 1 开始）Register 时返回错误，并记录注销的 Collector。
type failingRegisterer struct {
	prometheus.Registerer
	failAt, n    int
	unregistered int
	err          error
}

func (r *failingRegisterer) Register(c prometheus.Collector) error {
	r.n++
	if r.n == r.failAt {
		return r.err
	}
	return r.Registerer.Register(c)
}

func (r *failingRegisterer) Unregister(c prometheus.Collector) bool {
	r.unregistered++
	return r.Registerer.Unregister(c)
}

func TestRegisterError(t *testing.T) {
	t.Parallel()
	d, _ := newTestDB(&fakePool{}, false)
	reg := prometheus.NewRegistry()
	// 最后一个 Collector（连接池指标）注册失败：前 4 个事务指标被回滚，修正后可用同一名称重新注册。
	fr := &failingRegisterer{Registerer: reg, failAt: 5, err: errors.New("boom")}
	err := d.register(fr, func() poolStat { return poolStat{} })
	require.ErrorContains(t, err, "db: 注册指标")
	assert.Equal(t, 4, fr.unregistered)
	require.NoError(t, d.register(reg, func() poolStat { return poolStat{} }))

	// 同名连接池重复注册提示使用 WithName。
	err = d.register(reg, func() poolStat { return poolStat{} })
	require.ErrorContains(t, err, "WithName")
}

func TestPingAndChecker(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, _ := newTestDB(pool, false)
	require.NoError(t, d.Checker().Check(t.Context()))
	pool.pingErr = pgErr("57P03")
	err := d.Ping(t.Context())
	require.Error(t, err)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	d.Close()
	assert.True(t, pool.closed)
}

func TestPoolCollector(t *testing.T) {
	t.Parallel()
	c := newPoolCollector("p", func() poolStat {
		return poolStat{maxConns: 10, acquiredConns: 3, acquireCount: 7, acquireDuration: 1500000000}
	})
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(c))
	err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP iot_db_pool_acquired_conns 当前借出的连接数。
# TYPE iot_db_pool_acquired_conns gauge
iot_db_pool_acquired_conns{pool="p"} 3
# HELP iot_db_pool_acquires_total 成功借出连接的累计次数。
# TYPE iot_db_pool_acquires_total counter
iot_db_pool_acquires_total{pool="p"} 7
# HELP iot_db_pool_acquire_duration_seconds_total 成功借出连接的累计耗时。
# TYPE iot_db_pool_acquire_duration_seconds_total counter
iot_db_pool_acquire_duration_seconds_total{pool="p"} 1.5
`), "iot_db_pool_acquired_conns", "iot_db_pool_acquires_total", "iot_db_pool_acquire_duration_seconds_total")
	require.NoError(t, err)
}

func TestObserveTxWithoutSpan(t *testing.T) {
	t.Parallel()
	m := newDBMetrics("p")
	m.observeTx(context.Background(), nil, 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.txTotal.WithLabelValues("ok")), 0)
}
