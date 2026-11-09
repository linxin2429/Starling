package db

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/dengxinlin/iot-platform/pkg/db/dbtest"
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
	assert.NotNil(t, d.pool)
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
	d, _, _ := newTestDB(t, false)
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
	d, fake, _ := newTestDB(t, false)
	require.NoError(t, d.Checker().Check(t.Context()))
	fake.FailPing(pgErr("57P03"))
	err := d.Ping(t.Context())
	require.Error(t, err)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	d.Close()
	require.ErrorContains(t, d.Ping(t.Context()), "database is closed")
}

func TestFromSQLDB(t *testing.T) {
	t.Parallel()
	_, err := FromSQLDB(nil, Config{})
	require.Error(t, err)

	fake := dbtest.New()
	reg := prometheus.NewRegistry()
	d, err := FromSQLDB(fake.Open(), Config{AllowPlatform: true}, WithRegisterer(reg))
	require.NoError(t, err)
	t.Cleanup(d.Close)
	assert.Equal(t, "sql", d.Name())
	require.NoError(t, d.InTx(AsPlatform(t.Context()), func(ctx context.Context) error {
		return d.Conn(ctx).Exec("SELECT 1").Error
	}))
	n, err := testutil.GatherAndCount(reg)
	require.NoError(t, err)
	assert.Positive(t, n)
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		assert.NotContains(t, f.GetName(), "iot_db_pool_", "FromSQLDB 不导出连接池指标")
	}

	_, err = FromSQLDB(dbtest.New().Open(), Config{}, WithName("sql"), WithRegisterer(reg))
	require.ErrorContains(t, err, "WithName", "重复注册同名指标")
}

func TestArray(t *testing.T) {
	t.Parallel()
	a := Array([]string{"a", "b"})
	assert.True(t, a.Valid)
	assert.Equal(t, []string{"a", "b"}, a.Elements)
	require.Len(t, a.Dims, 1)
	assert.Equal(t, int32(2), a.Dims[0].Length)
	assert.Equal(t, int32(1), a.Dims[0].LowerBound)
	empty := Array[string](nil)
	assert.True(t, empty.Valid, "空切片是空数组而不是 NULL")
	assert.Equal(t, []pgtype.ArrayDimension{{Length: 0, LowerBound: 1}}, empty.Dims, "没有维度会被编码为 NULL")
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
