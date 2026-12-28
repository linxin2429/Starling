package data

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Metrics 仅在本服务的注册表中创建指标，不用设备、产品、租户等无界标签。
type Metrics struct {
	internalCalls, ruleDispatches                                                  *prometheus.CounterVec
	log                                                                            *slog.Logger
	rtt, latency, groups                                                           prometheus.Histogram
	inflight                                                                       prometheus.Gauge
	unmatched, resend, quota, timeoutWrites                                        prometheus.Counter
	results, failures, dispatches, rebuilds, repairs, broadcasts, publish, ignored *prometheus.CounterVec
	queue, overdue, intents, lag, missing                                          *prometheus.GaugeVec
}

func metric(name, help string) prometheus.CounterOpts {
	return prometheus.CounterOpts{Namespace: metrics.Namespace, Subsystem: "command", Name: name, Help: help}
}

func counter(name, help string, labels ...string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(metric(name, help), labels)
}

func gauge(name, help string, labels ...string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts(metric(name, help)), labels)
}

func histogram(name, help string) prometheus.Histogram {
	return prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: "command", Name: name, Help: help,
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 1, 2, 3, 5, 10, 20, 30, 60},
	})
}

// NewMetrics 注册固定指标，预置按增长告警的全部标签组合。
func NewMetrics(reg prometheus.Registerer, logger *slog.Logger) (*Metrics, error) {
	m := &Metrics{
		log:            logger,
		internalCalls:  counter("internal_calls_total", "内部调用的白名单判定结果。", "caller", "method", "result"),
		ruleDispatches: counter("rule_dispatch_total", "规则控制动作的授权与写出结果。", "trigger", "result"),
		rtt:            histogram("rtt_seconds", "从接入节点写出到设备应答的时间。"),
		latency:        histogram("dispatch_duration_seconds", "从收到请求到首次下发写出的时间。"),
		groups: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: "command", Name: "write_group_size",
			Help: "一个事务合并的写入数。", Buckets: []float64{1, 2, 4, 8, 16, 32, 64, maxGroup},
		}),
		inflight:      prometheus.NewGauge(prometheus.GaugeOpts(metric("sync_inflight", "本副本在途同步调用数。"))),
		unmatched:     prometheus.NewCounter(metric("reply_unmatched_total", "无法匹配送达或应答的次数。")),
		resend:        prometheus.NewCounter(metric("status_resend_degraded_total", "补发登记降级写入意图的次数。")),
		quota:         prometheus.NewCounter(metric("timer_quota_exceeded_total", "定时器登记配额超限条数。")),
		timeoutWrites: prometheus.NewCounter(metric("rrpc_timeout_write_failures_total", "同步超时写回失败次数。")),
		results:       counter("results_total", "指令终态计数。", "result"),
		failures:      counter("failures_total", "平台侧失败计数。", "reason"),
		dispatches:    counter("dispatch_total", "下发结果计数。", "trigger", "result"),
		rebuilds:      counter("queue_rebuilds_total", "队列重建和核对结果。", "cause", "result"),
		repairs:       counter("queue_repaired_total", "补齐的队列成员与触发点。", "kind"),
		broadcasts:    counter("broadcasts_total", "广播汇总结果。", "result"),
		publish:       counter("publish_failures_total", "实时消息推送失败次数。", "target"),
		ignored:       counter("ignored_total", "忽略的模拟事件与未知定时器计数。", "kind"),
		queue:         gauge("queue_length", "排队中的指令数。"),
		overdue:       gauge("overdue", "超过截止时间 90 秒仍未终结的指令数。"),
		intents:       gauge("timer_intents", "各状态下的定时器意图数量。", "state"),
		lag:           gauge("timer_intent_lag_seconds", "待处理意图的最长等待时间。", "kind"),
		missing:       gauge("queue_markers_not_ready", "尚未完成重建的键槽数。"),
	}
	m.preinitialize()
	for _, c := range []prometheus.Collector{
		m.rtt, m.latency, m.groups, m.inflight, m.unmatched, m.resend, m.quota, m.timeoutWrites,
		m.results, m.failures, m.dispatches, m.rebuilds, m.repairs, m.broadcasts, m.publish, m.ignored,
		m.queue, m.overdue, m.intents, m.lag, m.missing, m.internalCalls, m.ruleDispatches,
	} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("command: 注册指标: %w", err)
		}
	}
	return m, nil
}

// InternalCall 仅使用经过白名单归一的固定服务名、方法和结果。
func (m *Metrics) InternalCall(caller, method, result string) {
	m.internalCalls.WithLabelValues(caller, method, result).Inc()
}

// InitInternalCallDenial 预置拒绝指标以捕获第一次越权。
func (m *Metrics) InitInternalCallDenial(caller, method string) {
	m.internalCalls.WithLabelValues(caller, method, "denied")
}

// RuleDispatch 对每次独立写出复核和请求冲突计数。
func (m *Metrics) RuleDispatch(trigger, result string) {
	m.ruleDispatches.WithLabelValues(trigger, result).Inc()
}

func (m *Metrics) preinitialize() {
	triggers := []string{biz.RequestTrigger, biz.RetryTrigger, biz.ResendTrigger, biz.SweepTrigger, "refresh"}
	for _, trigger := range triggers {
		for _, result := range []string{
			"hash_mismatch", "epoch_regression", "unknown", "revoked", "target_unsafe", "written", "write_conflict",
		} {
			m.ruleDispatches.WithLabelValues(trigger, result)
		}
	}
	for _, e := range []*errorx.Error{
		biz.ErrOffline, biz.ErrNotSubscribed, biz.ErrRate, biz.ErrUnavailable, biz.ErrRejected, biz.ErrUnknown,
		biz.ErrRuleRevoked, biz.ErrRuleUnsafe,
		biz.ErrSuperseded, biz.ErrScript, biz.ErrPayload, biz.ErrQueueFull, biz.ErrQueueEvicted, biz.ErrAttempts,
	} {
		m.failures.WithLabelValues(e.Reason())
	}
	for _, cause := range []string{"marker_missing", "periodic"} {
		m.rebuilds.WithLabelValues(cause, "success")
		m.rebuilds.WithLabelValues(cause, "error")
	}
	m.publish.WithLabelValues("rt")
	m.publish.WithLabelValues("rpc_reply")
}

// transition 对每个实际提交的终态只计数一次，补记回执不重复计算。
func (m *Metrics) transition(ctx context.Context, old, current *biz.Command) {
	if !current.RepliedAt.IsZero() && !current.SentAt.IsZero() &&
		(old.RepliedAt.IsZero() || old.SentAt.IsZero()) {
		metrics.ObserveCtx(ctx, m.rtt, max(0, current.RepliedAt.Sub(current.SentAt).Seconds()))
	}
	if old.State.Final() || !current.State.Final() {
		return
	}
	result := string(current.State)
	if current.State == biz.Failed {
		if current.ErrorReason == "" {
			result = "reply_failed"
		} else {
			m.failures.WithLabelValues(current.ErrorReason).Inc()
		}
	}
	m.results.WithLabelValues(result).Inc()
}

// Dispatch 记录合并后的下发结果。
func (m *Metrics) Dispatch(ctx context.Context, trigger string, result biz.Result, elapsed time.Duration) {
	m.dispatches.WithLabelValues(trigger, string(result)).Inc()
	if trigger == biz.RequestTrigger && result == biz.Written {
		metrics.ObserveCtx(ctx, m.latency, elapsed.Seconds())
	}
}

// Waiting 调整本副本占用的同步名额数。
func (m *Metrics) Waiting(delta int) { m.inflight.Add(float64(delta)) }

func (m *Metrics) group(ctx context.Context, n int) { metrics.ObserveCtx(ctx, m.groups, float64(n)) }

// Unmatched 记录设备或消息标识无法匹配。
func (m *Metrics) Unmatched() { m.unmatched.Inc() }

// TimeoutWriteFailed 记录超时写回失败。
func (m *Metrics) TimeoutWriteFailed() { m.timeoutWrites.Inc() }

// ResendDegraded 记录补发改写意图。
func (m *Metrics) ResendDegraded() { m.resend.Inc() }

// Broadcast 记录广播汇总结果。
func (m *Metrics) Broadcast(result string) { m.broadcasts.WithLabelValues(result).Inc() }

// Ignored 记录模拟事件与未知定时器。
func (m *Metrics) Ignored(kind string) { m.ignored.WithLabelValues(kind).Inc() }

// Degraded 记录独立恢复路径中的故障，不记录报文、参数或外部错误的原文。
func (m *Metrics) Degraded(ctx context.Context, operation string, err error) {
	if operation == "rt" || operation == "rpc_reply" {
		m.publish.WithLabelValues(operation).Inc()
	}
	m.log.WarnContext(ctx, "指令操作降级", "operation", operation, "reason", errorx.ReasonOf(err))
}

// QuotaExceeded 记录一次定时器配额超限。
func (m *Metrics) QuotaExceeded() { m.quota.Inc() }

// Repaired 记录修复队列索引或补登记触发点。
func (m *Metrics) Repaired(kind string) { m.repairs.WithLabelValues(kind).Inc() }

// Rebuilt 记录重建或周期核对。
func (m *Metrics) Rebuilt(cause string, ok bool) {
	result := "error"
	if ok {
		result = "success"
	}
	m.rebuilds.WithLabelValues(cause, result).Inc()
}

// MarkersMissing 只由队列重建租约持有者调用。
func (m *Metrics) MarkersMissing(n int) { m.missing.WithLabelValues().Set(float64(n)) }

// ObserveStats 采样失败后移除统计时序，避免旧数据掩盖采集故障。
func (m *Metrics) ObserveStats(ctx context.Context, s *biz.Stats) {
	if s == nil {
		m.queue.Reset()
		m.overdue.Reset()
		m.intents.Reset()
		m.lag.Reset()
		return
	}
	m.queue.WithLabelValues().Set(float64(s.Queued))
	m.overdue.WithLabelValues().Set(float64(s.Overdue))
	m.intents.WithLabelValues("pending").Set(float64(s.Pending))
	m.intents.WithLabelValues("quarantined").Set(float64(s.Quarantined))
	for _, kind := range []string{biz.TimerExpire, biz.TimerRPC, biz.TimerRetry, biz.TimerResend} {
		m.lag.WithLabelValues(kind).Set(s.Lag[kind].Seconds())
	}
	if len(s.Backlog) > 0 {
		m.log.WarnContext(ctx, "租户重试意图等待超过一分钟", "backlog", s.Backlog)
	}
}

// ClearLeader 租约结束后移除仅由租约持有者输出的指标。
func (m *Metrics) ClearLeader(ctx context.Context) {
	m.ObserveStats(ctx, nil)
	m.missing.Reset()
}
