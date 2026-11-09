package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/dengxinlin/iot-platform/pkg/metrics"
)

// 指标子系统名（OBS-01：iot_db_*）。
const subsystem = "db"

// dbMetrics 是事务相关指标，带常量标签 pool。
type dbMetrics struct {
	txTotal    *prometheus.CounterVec
	txDuration prometheus.Histogram
	retries    *prometheus.CounterVec
	platformTx prometheus.Counter
}

func newDBMetrics(pool string) *dbMetrics {
	labels := prometheus.Labels{"pool": pool}
	return &dbMetrics{
		txTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "tx_total",
			Help: "InTx 事务数（含重试后的最终结果），result 为 ok 或 error。", ConstLabels: labels,
		}, []string{"result"}),
		txDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "tx_duration_seconds",
			Help: "InTx 事务总耗时（含重试与退避）。", ConstLabels: labels, Buckets: metrics.DurationBuckets,
		}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "tx_retries_total",
			Help: "因 40001 / 40P01 重试事务的次数，sqlstate 为触发重试的错误码。", ConstLabels: labels,
		}, []string{"sqlstate"}),
		platformTx: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "platform_tx_total",
			Help: "平台模式（跨租户）事务数，应与平台任务审计记录对应。", ConstLabels: labels,
		}),
	}
}

// observeTx 记录一次 InTx 的结果与耗时。
func (m *dbMetrics) observeTx(ctx context.Context, err error, d time.Duration) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	metrics.AddCtx(ctx, m.txTotal.WithLabelValues(result), 1)
	metrics.ObserveCtx(ctx, m.txDuration, d.Seconds())
}

// register 把事务指标与连接池 Collector（stat 非 nil 时）注册到 reg；失败时已注册的部分会被注销。
func (d *DB) register(reg prometheus.Registerer, stat func() poolStat) error {
	cs := []prometheus.Collector{d.metrics.txTotal, d.metrics.txDuration, d.metrics.retries, d.metrics.platformTx}
	if stat != nil {
		cs = append(cs, newPoolCollector(d.name, stat))
	}
	err := registerAll(reg, cs...)
	if err == nil {
		return nil
	}
	var are prometheus.AlreadyRegisteredError
	if errors.As(err, &are) {
		return fmt.Errorf("db: 连接池 %s 的指标已注册，请用 WithName 区分连接池: %w", d.name, err)
	}
	return fmt.Errorf("db: 注册指标: %w", err)
}

// registerAll 依次注册 cs，任一失败时注销已注册的部分并返回该错误（全部成功或全部不注册），
// 使调用方修正配置后可以用同样的名称重试。
func registerAll(reg prometheus.Registerer, cs ...prometheus.Collector) error {
	for i, c := range cs {
		if err := reg.Register(c); err != nil {
			for _, done := range cs[:i] {
				reg.Unregister(done)
			}
			return err
		}
	}
	return nil
}

// poolStat 是连接池统计的快照（与 pgxpool.Stat 对应）。
type poolStat struct {
	maxConns, totalConns, acquiredConns, idleConns, constructingConns int32

	acquireCount, canceledAcquireCount, emptyAcquireCount, newConnsCount int64
	maxLifetimeDestroyCount, maxIdleDestroyCount                         int64

	acquireDuration, emptyAcquireWaitTime time.Duration
}

// statOf 把 pgxpool.Stat 转换为快照。
func statOf(s *pgxpool.Stat) poolStat {
	return poolStat{
		maxConns:                s.MaxConns(),
		totalConns:              s.TotalConns(),
		acquiredConns:           s.AcquiredConns(),
		idleConns:               s.IdleConns(),
		constructingConns:       s.ConstructingConns(),
		acquireCount:            s.AcquireCount(),
		canceledAcquireCount:    s.CanceledAcquireCount(),
		emptyAcquireCount:       s.EmptyAcquireCount(),
		newConnsCount:           s.NewConnsCount(),
		maxLifetimeDestroyCount: s.MaxLifetimeDestroyCount(),
		maxIdleDestroyCount:     s.MaxIdleDestroyCount(),
		acquireDuration:         s.AcquireDuration(),
		emptyAcquireWaitTime:    s.EmptyAcquireWaitTime(),
	}
}

// poolMetric 描述一个连接池指标及其取值方式。
type poolMetric struct {
	desc  *prometheus.Desc
	typ   prometheus.ValueType
	value func(s poolStat) float64
}

// poolCollector 在每次抓取时读取连接池统计，导出 iot_db_pool_*（OBS 规范 USE 指标）。
type poolCollector struct {
	stat    func() poolStat
	metrics []poolMetric
}

func newPoolCollector(pool string, stat func() poolStat) *poolCollector {
	labels := prometheus.Labels{"pool": pool}
	desc := func(name, help string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(metrics.Namespace, subsystem, "pool_"+name), help, nil, labels)
	}
	gauge, counter := prometheus.GaugeValue, prometheus.CounterValue
	return &poolCollector{stat: stat, metrics: []poolMetric{
		{desc("max_conns", "连接池上限。"), gauge, func(s poolStat) float64 { return float64(s.maxConns) }},
		{
			desc("total_conns", "连接池当前连接总数（含建立中、空闲、借出）。"), gauge,
			func(s poolStat) float64 { return float64(s.totalConns) },
		},
		{desc("acquired_conns", "当前借出的连接数。"), gauge, func(s poolStat) float64 { return float64(s.acquiredConns) }},
		{desc("idle_conns", "当前空闲连接数。"), gauge, func(s poolStat) float64 { return float64(s.idleConns) }},
		{
			desc("constructing_conns", "正在建立的连接数。"), gauge,
			func(s poolStat) float64 { return float64(s.constructingConns) },
		},
		{
			desc("acquires_total", "成功借出连接的累计次数。"), counter,
			func(s poolStat) float64 { return float64(s.acquireCount) },
		},
		{
			desc("canceled_acquires_total", "借连接时因 ctx 取消而失败的累计次数。"), counter,
			func(s poolStat) float64 { return float64(s.canceledAcquireCount) },
		},
		{
			desc("empty_acquires_total", "借连接时池中无空闲连接、需要等待或新建的累计次数。"), counter,
			func(s poolStat) float64 { return float64(s.emptyAcquireCount) },
		},
		{
			desc("new_conns_total", "新建连接的累计次数。"), counter,
			func(s poolStat) float64 { return float64(s.newConnsCount) },
		},
		{
			desc("max_lifetime_destroys_total", "因超过最长存活时间而关闭的连接累计数。"), counter,
			func(s poolStat) float64 { return float64(s.maxLifetimeDestroyCount) },
		},
		{
			desc("max_idle_destroys_total", "因空闲超时而关闭的连接累计数。"), counter,
			func(s poolStat) float64 { return float64(s.maxIdleDestroyCount) },
		},
		{
			desc("acquire_duration_seconds_total", "成功借出连接的累计耗时。"), counter,
			func(s poolStat) float64 { return s.acquireDuration.Seconds() },
		},
		{
			desc("empty_acquire_wait_seconds_total", "池中无空闲连接时等待的累计耗时。"), counter,
			func(s poolStat) float64 { return s.emptyAcquireWaitTime.Seconds() },
		},
	}}
}

// Describe 实现 prometheus.Collector。
func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, m := range c.metrics {
		ch <- m.desc
	}
}

// Collect 实现 prometheus.Collector。
func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.stat()
	for _, m := range c.metrics {
		ch <- prometheus.MustNewConstMetric(m.desc, m.typ, m.value(s))
	}
}
