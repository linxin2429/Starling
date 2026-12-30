package data

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

// ingestMetrics 只按有限阶段、结果和配置分区标记，不携带源序号、消息摘要或租户。
type ingestMetrics struct {
	rulePoints, ingestFailures, planBytes, planParts *prometheus.CounterVec
	receiptBatches, receiptItems, verifyItems        *prometheus.CounterVec
	planReads                                        *prometheus.CounterVec
	planUsage, planMemory                            *prometheus.GaugeVec
	ordinaryMemory, exclusiveMemory                  prometheus.Gauge
	planSize, receiptSize, verifyDuration            *prometheus.HistogramVec
	ioDuration                                       *prometheus.HistogramVec
	ioItems                                          *prometheus.CounterVec
	planFresh                                        prometheus.Counter
	receiptPools                                     []string
}

func ingestHistogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: "processor", Name: name, Help: help, Buckets: buckets,
	}, labels)
}

// OBS-12 将非标准分区和额外脚本池收拢，含桶的最坏序列数分别为
// 计划大小 9×3×24=648，校验 9×6×11=594，凭证大小 (9+65)×10=740。
func newIngestMetrics(pools []string) ingestMetrics {
	m := ingestMetrics{
		receiptPools:   slices.Clone(pools[:min(64, len(pools))]),
		rulePoints:     counter("rule_points_total", "按实际发布的属性点统计实时资格及原因。", "result"),
		ingestFailures: counter("ingest_failures_total", "来源证明失败次数。", "stage"),
		planUsage:      gauge("ingest_plan_usage_ratio", "本分区规范化计划已用容量占比。", "partition"),
		planBytes:      counter("ingest_plan_bytes_total", "提交规范化计划的字节数。", "partition", "phase"),
		planParts:      counter("ingest_plan_parts_total", "提交规范化计划的分片数（内联计一片）。", "partition", "phase"),
		receiptBatches: counter("ingest_receipts_total", "已确认发布的处理凭证批次数。", "source"),
		receiptItems:   counter("ingest_receipt_items_total", "已确认发布的处理凭证序号数。", "source"),
		verifyItems:    counter("ingest_verified_total", "获得明确关闭边界校验确认的计划数。", "partition"),
		planMemory:     gauge("ingest_plan_memory_bytes", "规范化计划实际预留的在途字节数。", "class"),
		ioDuration: ingestHistogram("ingest_io_seconds", "技术请求等待名额或发出至应答的耗时。",
			[]float64{.00001, .0001, .0005, .001, .002, .005, .01, .02, .05, .1}, "operation", "stage"),
		ioItems:   counter("ingest_io_items_total", "各类技术请求提交的项数，含失败请求。", "operation"),
		planFresh: counter("ingest_plan_fresh_total", "经分区查空免去逐条读取的上报数。").WithLabelValues(),
		planReads: counter("ingest_plan_reads_total", "已选规范化结果的读回次数。", "partition", "reason"),
		planSize: ingestHistogram("ingest_plan_size_bytes", "提交的完整规范化计划大小。",
			prometheus.ExponentialBuckets(512, 2, 21), "partition", "phase"),
		receiptSize: ingestHistogram("ingest_receipt_size_bytes", "已确认凭证的消息大小，含头。",
			prometheus.ExponentialBuckets(256, 2, 7), "source", "partition", "pool"),
		verifyDuration: ingestHistogram("ingest_verification_seconds", "关闭边界条件校验批次耗时，含排队。",
			[]float64{.001, .005, .01, .015, .02, .03, .04, .05}, "partition", "result"),
	}
	m.ordinaryMemory = m.planMemory.WithLabelValues("ordinary")
	m.exclusiveMemory = m.planMemory.WithLabelValues("exclusive")
	initLabels(m.rulePoints, "eligible", "simulated", "backfill", "late", "future", "missing")
	initLabels(m.ingestFailures, "guard", "lookup", "selection", "verify", "verify_timeout",
		"corrupt", "receipt", "pressure")
	initLabels(m.receiptBatches, "uplink", "script_retry")
	initLabels(m.receiptItems, "uplink", "script_retry")
	return m
}

func (m *Metrics) observeIO(operation string, wait, elapsed time.Duration, items int) {
	m.ioDuration.WithLabelValues(operation, "wait").Observe(wait.Seconds())
	if items > 0 {
		m.ioDuration.WithLabelValues(operation, "request").Observe(elapsed.Seconds())
		m.ioItems.WithLabelValues(operation).Add(float64(items))
	}
}

func (m *Metrics) failIngest(stage string) { m.ingestFailures.WithLabelValues(stage).Inc() }

func partitionLabel(p int) string {
	if p >= mq.DefaultPartitions {
		return "other"
	}
	return strconv.Itoa(p)
}

func (m *Metrics) observeReceipt(key receiptSource, n, size int) {
	label, partition := "uplink", partitionLabel(key.partition)
	if key.pool != "" {
		label, partition = "script_retry", ""
		if !slices.Contains(m.receiptPools, key.pool) {
			key.pool = "*"
		}
	}
	m.receiptBatches.WithLabelValues(label).Inc()
	m.receiptItems.WithLabelValues(label).Add(float64(n))
	m.receiptSize.WithLabelValues(label, partition, key.pool).Observe(float64(size))
}

func verifyResult(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, ingest.ErrAmbiguous):
		return "ambiguous"
	}
	if api, ok := errors.AsType[*jetstream.APIError](err); ok {
		switch int(api.ErrorCode) {
		case 10071:
			return "stale"
		case 10164:
			return "conflict"
		}
	}
	return "error"
}

// reportUsage 仅在采完全部分区后更新，额外分区按最满者上报，保留停止线告警。
func (i *Ingest) reportUsage() {
	var peak float64
	for p := range i.parts {
		space := &i.parts[p].space
		space.mu.Lock()
		u := space.usage
		space.mu.Unlock()
		if u.MaxBytes == 0 {
			continue
		}
		ratio := float64(u.Bytes) / float64(u.MaxBytes)
		if p < mq.DefaultPartitions {
			i.metrics.planUsage.WithLabelValues(partitionLabel(p)).Set(ratio)
		} else {
			peak = max(peak, ratio)
		}
	}
	if len(i.parts) > mq.DefaultPartitions {
		i.metrics.planUsage.WithLabelValues("other").Set(peak)
	}
}
