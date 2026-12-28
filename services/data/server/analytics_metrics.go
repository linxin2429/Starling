package server

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// analyticsMetrics 复用查询入口的 RED 指标，另计分析代价、汇总、导出和按原字节核销的结果。
type analyticsMetrics struct {
	scanned, fallback, windows, integrity, stageBytes metrics.Counter
	status, parts, checks, grants, orphans            metrics.Counter
	delay, export                                     metrics.Histogram
	overdue, scanTime, atRisk, inspected              metrics.Gauge
}

func newAnalyticsMetrics(reg prometheus.Registerer) *analyticsMetrics {
	s := metrics.NewScope(reg, "data")
	granularity := metrics.Enum("granularity", "hour day")
	long := []float64{1, 5, 30, 60, 300, 600, 900, 1800, 2700, 3600, 5400, 7200}
	return &analyticsMetrics{
		scanned: s.Counter("analysis_scanned_rows", "分析为跨档位归并读取的原始行数。",
			metrics.Enum("query", "state interpolation rollup rule_aggregate rule_execution")),
		fallback: s.Counter("analysis_fallback", "分析请求执行回读的原因次数。",
			metrics.Enum("cause", "reorder overlap split")),
		delay: s.Histogram("rollup_delay_seconds", "近期窗口从计划时刻到整代发布的时延，含 900、3600 秒桶。",
			long, granularity),
		windows: s.Counter("rollup_windows", "汇总窗口状态变化次数，单列后续补算。",
			granularity, metrics.Enum("result", "published repaired stale gap invalid")),
		overdue:  s.Gauge("rollup_overdue", "完整扫描确认的超时未发布窗口数。", granularity),
		scanTime: s.Gauge("rollup_scan_timestamp_seconds", "最近一轮成功采集窗口存量的完成时刻。", granularity),
		integrity: s.Counter("rollup_integrity_errors", "汇总发布或读取时确认的完整性异常次数。",
			metrics.Enum("kind", "digest manifest generation missing")),
		export: s.Histogram("export_duration_seconds", "创建导出到终态的耗时，含 5 秒至 2 小时各档。",
			long, metrics.Enum("format", "csv xlsx"),
			metrics.Enum("result", "succeeded failed_dependency failed_business canceled")),
		stageBytes: s.Counter("export_stage_bytes", "暂存、重试和成品实际写入的字节总数。",
			metrics.Enum("stage", "stage retry final")),
		atRisk: s.Gauge("status_prefix_at_risk", "一小时内将失去完整前缀且下一基线未就绪的状态序列数。"),
		status: s.Counter("status_prefix_invalid", "状态前缀不可用或失效的原因次数。",
			metrics.Enum("cause", "missing expired late conflict")),
		parts: s.Counter("aggregate_parts", "规则分片计算、租约与重建结果次数。",
			metrics.Enum("result", "completed lease_lost recomputed failed")),
		checks: s.Counter("archive_checks", "按原始摘要逐条核销的查询结果次数。",
			metrics.Enum("result", "match missing conflict unknown")),
		grants: s.Counter("grants", "数据访问的授权复核次数。",
			metrics.Enum("operation", "query archive export sign policy"),
			metrics.Enum("result", "allowed denied unavailable")),
		orphans: s.Counter("orphan_findings", "按巡检对象分类记录的孤儿总数。",
			metrics.Enum("kind", "task policy batch manifest quota ingest status aggregate")),
		inspected: s.Gauge("last_inspection_timestamp_seconds", "主库最近一次完整巡检的完成时刻。"),
	}
}

// Scanned 记录额外回读的原始行数。
func (m *analyticsMetrics) Scanned(ctx context.Context, query string, n int64) {
	if m != nil {
		m.scanned.Add(ctx, n, query)
	}
}

// Fallback 记录跨档位分析回退为原始行归并的原因。
func (m *analyticsMetrics) Fallback(ctx context.Context, cause string) {
	if m != nil {
		m.fallback.Inc(ctx, cause)
	}
}

// Rollup 对近期首次发布计时，补算和缺口只计窗口数。
func (m *analyticsMetrics) Rollup(ctx context.Context, granularity, result string, d time.Duration) {
	if m == nil {
		return
	}
	m.windows.Inc(ctx, granularity, result)
	if strings.EqualFold(result, "published") {
		m.delay.Observe(ctx, d.Seconds(), granularity)
	}
}

// RollupScanned 仅在完成整轮扫描后更新存量和巡检水位，区分零待办与陈旧样本。
func (m *analyticsMetrics) RollupScanned(granularity string, n int64, at time.Time) {
	if m != nil && !at.IsZero() {
		m.overdue.Set(float64(n), granularity)
		m.scanTime.Set(float64(at.Unix()), granularity)
	}
}

// RollupIntegrity 记录不能通过完整性核验的批次。
func (m *analyticsMetrics) RollupIntegrity(ctx context.Context, kind string) {
	if m != nil {
		m.integrity.Inc(ctx, kind)
	}
}

// Export 只在导出终态提交后记录一次。
func (m *analyticsMetrics) Export(ctx context.Context, format, result string, d time.Duration) {
	if m != nil {
		m.export.Observe(ctx, d.Seconds(), format, result)
	}
}

// StageBytes 记录对象存储各阶段的实际写入成本。
func (m *analyticsMetrics) StageBytes(ctx context.Context, stage string, n int64) {
	if m != nil {
		m.stageBytes.Add(ctx, n, stage)
	}
}

// StatusPrefixAtRisk 更新首个可证明基线即将过期的设备总数。
func (m *analyticsMetrics) StatusPrefixAtRisk(n int64) {
	if m != nil {
		m.atRisk.Set(float64(n))
	}
}

// StatusInvalid 记录不能形成完整状态前缀的原因。
func (m *analyticsMetrics) StatusInvalid(ctx context.Context, cause string) {
	if m != nil {
		m.status.Inc(ctx, cause)
	}
}

// AggregatePart 按结果记录规则聚合分片。
func (m *analyticsMetrics) AggregatePart(ctx context.Context, result string) {
	if m != nil {
		m.parts.Inc(ctx, result)
	}
}

// ArchiveCheck 逐件记录写入摘要的查证结论。
func (m *analyticsMetrics) ArchiveCheck(ctx context.Context, result string) {
	if m != nil {
		m.checks.Inc(ctx, result)
	}
}

// Grant 区分授权拒绝和依赖不可用。
func (m *analyticsMetrics) Grant(ctx context.Context, operation, result string) {
	if m != nil {
		m.grants.Inc(ctx, operation, result)
	}
}

// Orphan 记录经租户事务复核的新增孤儿数。
func (m *analyticsMetrics) Orphan(ctx context.Context, kind string, n int64) {
	if m != nil {
		m.orphans.Add(ctx, n, kind)
	}
}

// LastInspection 更新最后一次完整巡检的持久化时间。
func (m *analyticsMetrics) LastInspection(at time.Time) {
	if m != nil && !at.IsZero() {
		m.inspected.Set(float64(at.Unix()))
	}
}
