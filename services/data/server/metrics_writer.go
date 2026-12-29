package server

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// ingestMetrics 区分原始点、合格镜像、处理凭证和规则执行记录的确认边界。
type ingestMetrics struct {
	records, gaps, batches, blocks, mirrors metrics.Counter
	unproven, expired                       metrics.Counter
	execDelay, receiptDelay, mirrorDelay    metrics.Histogram
	checkpoint, ready, missing              metrics.Gauge
}

func newIngestMetrics(reg prometheus.Registerer) *ingestMetrics {
	s := metrics.NewScope(reg, "data")
	return &ingestMetrics{
		unproven: s.Counter("writer_unproven_failures", "不参与来源证明的设备事件永久失败次数。",
			metrics.Enum("type", "log job ota req")),
		expired: s.Counter("writer_points_expired", "接收时已超出保留范围的数据点数。",
			metrics.Enum("consumer", service.WriterTD)),
		records: s.Counter("rule_exec_records", "执行摘要写入结果次数。",
			metrics.Enum("result", "written retry expired invalid gap")),
		execDelay: s.Histogram("rule_exec_delay_seconds", "原始记录时间至写入确认，含 5 秒桶。",
			[]float64{.005, .01, .05, .1, .5, 1, 2, 4, 5, 10, 30, 60, 300, 900, 1800, 3600, 7200}),
		checkpoint: s.Gauge("ingest_checkpoint_age_seconds", "距可用截点的秒数，无基线时从首次尝试计算。"),
		ready:      s.Gauge("ingest_checkpoint_ready", "是否有可用于读取规则窗口的完整截点。"),
		missing: s.Gauge("ingest_missing_sequences", "冻结截点内尚未获得证明的原序号数。",
			metrics.Enum("source", "uplink script_retry events")),
		gaps: s.Counter("coverage_gaps", "新确认不可覆盖的缺口总数。",
			metrics.Enum("source", "raw mirror status ingest"),
			metrics.Enum("cause", "upgrade missing write model retention epoch")),
		batches: s.Counter("ingest_receipts", "上行处理凭证批次的确认和拒绝次数。",
			metrics.Enum("result", "committed duplicate rejected failed")),
		blocks:       s.Counter("ingest_merged_blocks", "凭证连续前缀事务已折叠的位图块数。"),
		receiptDelay: s.Histogram("ingest_receipt_duration_seconds", "上行凭证一批的处理耗时。", nil),
		mirrors: s.Counter("mirror_records", "合格数值镜像的写入结果次数。",
			metrics.Enum("result", "written retry invalid")),
		mirrorDelay: s.Histogram("mirror_delay_seconds", "合格数值镜像已写入的延迟，含 1 秒桶。", nil),
	}
}

// UnprovenFailure 记录不阻断来源前缀的永久失败。
func (m *ingestMetrics) UnprovenFailure(ctx context.Context, kind string) {
	if m != nil {
		m.unproven.Inc(ctx, kind)
	}
}

// ExpiredPoints 只统计设备上报时已经越界的点。
func (m *ingestMetrics) ExpiredPoints(ctx context.Context, n int) {
	if m != nil {
		m.expired.Add(ctx, int64(n), service.WriterTD)
	}
}

// RuleExec 记一条归档结果。未确认的重试、过期和隔离不能算作写入成功。
func (m *ingestMetrics) RuleExec(ctx context.Context, result string, d time.Duration) {
	if m == nil {
		return
	}
	m.records.Inc(ctx, result)
	if strings.EqualFold(result, "written") {
		m.execDelay.Observe(ctx, d.Seconds())
	}
}

// Checkpoint 在时钟推进后更新最近可用截点的年龄与就绪状态。
func (m *ingestMetrics) Checkpoint(ready bool, age time.Duration) {
	if m == nil {
		return
	}
	m.checkpoint.Set(max(age, 0).Seconds())
	if ready {
		m.ready.Set(1)
	} else {
		m.ready.Set(0)
	}
}

// Missing 只能使用真实未证位数，不能使用最后序号与最高已见序号的差值。
func (m *ingestMetrics) Missing(source string, n int64) {
	if m != nil {
		m.missing.Set(float64(n), source)
	}
}

// CoverageGap 在确认不可恢复时记录新增缺口。
func (m *ingestMetrics) CoverageGap(ctx context.Context, source, cause string) {
	if m != nil {
		m.gaps.Inc(ctx, source, cause)
	}
}

// IngestBatch 记录一批凭证结果和实际已提交的折叠块数。
func (m *ingestMetrics) IngestBatch(ctx context.Context, result string, blocks int, d time.Duration) {
	if m != nil {
		m.batches.Inc(ctx, result)
		m.receiptDelay.Observe(ctx, d.Seconds())
		if strings.EqualFold(result, "committed") {
			m.blocks.Add(ctx, int64(blocks))
		}
	}
}

// Mirror 单独计量合格镜像，只有写入确认才上报最终延迟。
func (m *ingestMetrics) Mirror(ctx context.Context, result string, d time.Duration) {
	if m == nil {
		return
	}
	m.mirrors.Inc(ctx, result)
	if strings.EqualFold(result, "written") {
		m.mirrorDelay.Observe(ctx, d.Seconds())
	}
}
