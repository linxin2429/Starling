package data

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// Metrics 记录当前副本持有的分片。标签只有调用方、方法、动作及结果，不含租户或业务键。
type Metrics struct {
	clock                                 clock.Clock
	cron                                  cronMetrics
	operations, calls, fires, indexErrors *prometheus.CounterVec
	fireDelay                             prometheus.Histogram
	degraded                              prometheus.Gauge

	mu     sync.Mutex
	shards [biz.ShardCount]shardSample
}

type shardSample struct {
	pending            int64
	cron               biz.CronSample
	orphans            int64
	inspectionFailed   bool
	watermark, expired time.Time
}

// NewMetrics 注册计数器与抓取时计算的水位，即使首次扫描一直未成功也能观察到滞后。
func NewMetrics(reg prometheus.Registerer, c clock.Clock) (*Metrics, error) {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: conf.Name, Name: name, Help: help,
		}, labels)
	}
	gauge := func(name, help string) prometheus.GaugeOpts {
		return prometheus.GaugeOpts{Namespace: metrics.Namespace, Subsystem: conf.Name, Name: name, Help: help}
	}
	m := &Metrics{
		clock:       c,
		operations:  counter("timer_operations_total", "逐条登记与取消结果。", "caller", "outcome"),
		calls:       counter("internal_calls_total", "内部方法按调用方的授权结果。", "caller", "method", "result"),
		fires:       counter("fires_total", "到期发布及条件标记结果。", "result"),
		indexErrors: counter("index_errors_total", "近端索引或副本名单操作失败次数。", "operation"),
		fireDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: conf.Name, Name: "fire_delay_seconds", Help: "应投递时刻至发布确认的秒数。",
			Buckets: []float64{
				.01, .025, .05, .1, .2, .3, .5, .7, .8, .9, .95, 1, 1.05, 1.1, 1.2, 1.5,
				2, 5, 10, 20, 30, 60, 300,
			},
		}),
		degraded: prometheus.NewGauge(gauge("index_degraded", "近端索引故障且已切换至 200 毫秒扫描时为 1。")),
	}
	for _, r := range []biz.FiredResult{biz.FirePublished, biz.FireDuplicate, biz.FireFailed, biz.FireStale} {
		m.fires.WithLabelValues(string(r))
	}
	if err := m.registerCron(reg); err != nil {
		return nil, err
	}
	if reg == nil {
		return m, nil
	}
	for _, item := range []prometheus.Collector{
		m.operations, m.calls, m.fires, m.fireDelay, m.indexErrors, m.degraded,
		prometheus.NewGaugeFunc(gauge("timers_pending", "本副本持有分片中待到期的定时器总数。"), m.totalPending),
		prometheus.NewGaugeFunc(gauge("dispatch_lag_seconds", "本副本持有分片中的最大投递滞后。"),
			func() float64 { return m.lag(false) }),
		prometheus.NewGaugeFunc(gauge("purge_lag_seconds", "本副本最早一行超过保留期而未删除的秒数。"),
			func() float64 { return m.lag(true) }),
	} {
		if err := reg.Register(item); err != nil {
			return nil, fmt.Errorf("scheduler: 注册指标: %w", err)
		}
	}
	return m, nil
}

func (m *Metrics) totalPending() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, s := range &m.shards {
		n += s.pending
	}
	return float64(n)
}

func (m *Metrics) lag(purge bool) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	var lag time.Duration
	for _, s := range &m.shards {
		start := s.watermark
		if purge {
			start = s.expired
		}
		if !start.IsZero() {
			lag = max(lag, now.Sub(start))
		}
	}
	return lag.Seconds()
}

// InitCaller 预先登记权限拒绝与操作序列，让首次拒绝能被告警发现。
func (m *Metrics) InitCaller(caller, method string) {
	m.calls.WithLabelValues(caller, method, authz.CallDenied)
	if caller == authz.UnknownCaller {
		return
	}
	for _, o := range []biz.Outcome{
		biz.Created, biz.Replaced, biz.Unchanged, biz.Superseded,
		biz.QuotaExceeded, biz.CancelSucceeded, biz.NotFound, biz.KeptNewer,
	} {
		m.operations.WithLabelValues(caller, string(o))
	}
}

// InternalCall 是鉴权器的调用结果回调，未知服务合并到 unknown。
func (m *Metrics) InternalCall(caller, method, result string) {
	m.calls.WithLabelValues(caller, method, result).Inc()
}

// Operation 记录已提交的登记与取消结果。
func (m *Metrics) Operation(caller string, outcome biz.Outcome, n int) {
	m.operations.WithLabelValues(caller, string(outcome)).Add(float64(n))
}

// Fired 记录到期发布与状态标记结果。
func (m *Metrics) Fired(result biz.FiredResult, n int) {
	m.fires.WithLabelValues(string(result)).Add(float64(n))
}

// FireDelay 记录 PubAck 时间减去计划到期时间与登记时间中的较大者。
func (m *Metrics) FireDelay(ctx context.Context, d time.Duration) {
	metrics.ObserveCtx(ctx, m.fireDelay, d.Seconds())
}

// IndexError 按固定操作记录索引与副本名单故障。
func (m *Metrics) IndexError(op string) { m.indexErrors.WithLabelValues(op).Inc() }

// IndexDegraded 标记是否已因索引不可用切换至短周期扫描。
func (m *Metrics) IndexDegraded(degraded bool) {
	if degraded {
		m.degraded.Set(1)
	} else {
		m.degraded.Set(0)
	}
}

// Watermark 在开始任期和完成扫描时更新。
func (m *Metrics) Watermark(shard int, t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shards[shard].watermark = t
}

// Pending 记录分片待投递行数。
func (m *Metrics) Pending(shard int, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shards[shard].pending = n
}

// PurgeLag 记录分片最早逾期行的时间，清理已完成时重置。
func (m *Metrics) PurgeLag(shard int, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d > 0 {
		m.shards[shard].expired = m.clock.Now().Add(-d)
	} else {
		m.shards[shard].expired = time.Time{}
	}
}

// Forget 任期结束时清除对应分片的全部采样。
func (m *Metrics) Forget(shard int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shards[shard] = shardSample{}
}
