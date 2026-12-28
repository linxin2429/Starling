package data

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

type cronMetrics struct {
	decisions, publish, queries *prometheus.CounterVec
	delay, duration             prometheus.Histogram
	partitions, skew            prometheus.Gauge
}

func (m *Metrics) registerCron(reg prometheus.Registerer) error {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: conf.Name, Name: "cron_" + name, Help: help,
		}, labels)
	}
	gauge := func(name, help string) prometheus.GaugeOpts {
		return prometheus.GaugeOpts{Namespace: metrics.Namespace, Subsystem: conf.Name, Name: name, Help: help}
	}
	hist := func(name, help string) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: conf.Name, Name: "cron_" + name, Help: help,
			Buckets: []float64{
				.005, .01, .025, .05, .1, .2, .3, .5, .7, .8, .9, .95, 1, 1.05, 1.1, 1.2, 1.5,
				2, 5, 10, 20, 30, 60, 300,
			},
		})
	}
	c := &m.cron
	c.decisions = counter("decisions_total", "周期计划按决定结果计数。", "owner", "policy", "result")
	c.publish = counter("publish_total", "周期计划逐条发布结果。", "owner", "result")
	c.queries = counter("queries_total", "调度器权威查询结果。", "method", "result")
	c.delay = hist("fire_delay_seconds", "周期计划应投递时刻到收到总线确认的秒数。")
	c.duration = hist("publish_duration_seconds", "周期计划一批发布耗时秒数。")
	c.partitions = prometheus.NewGauge(gauge("cron_future_partitions", "未来三个月内已挂载的完整流水月分区数。"))
	c.skew = prometheus.NewGauge(gauge("clock_skew_seconds", "本地与应用主库的时钟偏差绝对秒数。"))
	for _, owner := range []string{"rule", "data", "alarm", "notify"} {
		for _, outcome := range []biz.FiredResult{biz.FireFailed, biz.FirePublished, biz.FireDuplicate} {
			c.publish.WithLabelValues(owner, string(outcome))
		}
		c.decisions.WithLabelValues(owner, string(biz.Latest), "blocked")
	}
	c.queries.WithLabelValues("ListCronOccurrences", "truncated")
	if reg == nil {
		return nil
	}
	for _, item := range []prometheus.Collector{
		c.decisions, c.publish, c.queries, c.delay, c.duration, c.partitions, c.skew,
		prometheus.NewGaugeFunc(gauge("cron_pending", "本副本未确认的周期快照数。"),
			func() float64 { return m.progress().pending }),
		prometheus.NewGaugeFunc(gauge("cron_oldest_pending_seconds", "最老周期快照等待确认的秒数。"),
			func() float64 { return m.progress().oldest }),
		prometheus.NewGaugeFunc(gauge("cron_due_lag_seconds", "最早未决定计划点逾期秒数。"),
			func() float64 { return m.progress().lag }),
		prometheus.NewGaugeFunc(gauge("cron_blocked", "阻塞定义总数。"),
			func() float64 { return m.progress().blocked }),
		prometheus.NewGaugeFunc(gauge("cron_orphans", "最近分片巡检发现的孤儿和不一致数。"),
			func() float64 { return m.progress().orphans }),
		prometheus.NewGaugeFunc(gauge("cron_inspection_failed", "本副本持有且最近一次本地一致性巡检失败的分片数。"),
			func() float64 { return m.progress().inspectionFailed }),
	} {
		if err := reg.Register(item); err != nil {
			return fmt.Errorf("scheduler: 注册周期调度指标: %w", err)
		}
	}
	return nil
}

type cronProgress struct {
	pending, oldest, lag, blocked, orphans, inspectionFailed float64
}

func (m *Metrics) progress() cronProgress {
	m.mu.Lock()
	defer m.mu.Unlock()
	var p cronProgress
	now := m.clock.Now()
	for _, shard := range &m.shards {
		p.pending += float64(shard.cron.Pending)
		p.blocked += float64(shard.cron.Blocked)
		p.orphans += float64(shard.orphans)
		if shard.inspectionFailed {
			p.inspectionFailed++
		}
		if t := shard.cron.Oldest; t != nil {
			p.oldest = max(p.oldest, now.Sub(*t).Seconds())
		}
		if t := shard.cron.Due; t != nil {
			p.lag = max(p.lag, now.Sub(*t).Seconds())
		}
	}
	return p
}

// CronDecision 记录已提交的决定或闭合的缺口。
func (m *Metrics) CronDecision(owner string, policy biz.Policy, result string) {
	m.cron.decisions.WithLabelValues(owner, string(policy), result).Inc()
}

// CronPublish 逐条计 PubAck、重复或失败。只把已确认的快照计入成功时延。
func (m *Metrics) CronPublish(ctx context.Context, owner string, result biz.FiredResult, delay time.Duration) {
	m.cron.publish.WithLabelValues(owner, string(result)).Inc()
	if result == biz.FirePublished || result == biz.FireDuplicate {
		metrics.ObserveCtx(ctx, m.cron.delay, delay.Seconds())
	}
}

// CronPublishDuration 按批计入发布耗时，包含失败批。
func (m *Metrics) CronPublishDuration(ctx context.Context, elapsed time.Duration) {
	metrics.ObserveCtx(ctx, m.cron.duration, elapsed.Seconds())
}

// CronQuery 记录主动查询中的缺号、异常或成功，不以查询条件作为标签。
func (m *Metrics) CronQuery(method, result string) {
	m.cron.queries.WithLabelValues(method, result).Inc()
}

// CronSample 按分片更新进度，绝对时刻在抓取时计算滞后。
func (m *Metrics) CronSample(shard int, sample biz.CronSample) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shards[shard].cron = sample
	m.cron.partitions.Set(float64(sample.FuturePartitions))
}

// CronOrphans 恢复或更新本任期持有分片的最近核验结果。
func (m *Metrics) CronOrphans(shard int, count int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shards[shard].orphans = count
}

// CronInspectionFailed 记录本地一致性巡检故障，成功重试或任期结束时清除。
func (m *Metrics) CronInspectionFailed(shard int, failed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shards[shard].inspectionFailed = failed
}
