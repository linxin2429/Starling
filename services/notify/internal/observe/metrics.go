// Package observe 分开记录通知的持久接管、逻辑目标、外部尝试和供应商回证。
package observe

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// Metrics 将业务指标登记到各自进程的应用注册表，不包含接收地址或业务键。
type Metrics struct {
	requests, targets, attempts, receipts metrics.Counter
	merged, calls, integrity, sli         metrics.Counter
	ready, unresolved, partitions         metrics.Gauge
	batchTargets, batchTime               metrics.Gauge
	inbox, dispatch                       metrics.Histogram
}

// New 在当前服务注册一次。按渠道拆分尝试，按目标结算 SLI，按原始请求统计接管。
func New(reg prometheus.Registerer) *Metrics {
	s := metrics.NewScope(reg, "notify")
	channel := metrics.Enum("channel", "inbox smtp ali_sms tencent_sms ali_voice dingtalk feishu wecom webhook")
	const methods = "GetRoute GetNotificationResult RetryNotification GetDispatchOffer ArmDispatch " +
		"GetDispatchMaterial ReportDispatch"
	return &Metrics{
		requests: s.Counter("requests", "通知请求的接管与拒绝次数。",
			metrics.Enum("source", "rule alarm announcement test"),
			metrics.Enum("result", "accepted duplicate denied quarantined limited error")),
		targets: s.Counter("targets", "每个逻辑目标各次已提交的状态变化，含后续修正。", channel,
			metrics.Enum("state", "queued processing accepted delivered failed suppressed unknown partial"),
			metrics.Enum("reason", "ok denied expired merged limited unavailable preference")),
		attempts: s.Counter("attempts", "外部发送、验证、探测和查证的物理尝试次数。", channel,
			metrics.Enum("operation", "send verify probe query"),
			metrics.Enum("result", "not_sent rejected accepted delivered failed pending unknown connected")),
		receipts: s.Counter("receipts", "供应商回证处理结果次数。", channel,
			metrics.Enum("result", "confirmed delivered failed duplicate conflict stale unverified")),
		ready: s.Gauge("ready_age_seconds", "已可调度工作中最早一个的等待秒数。",
			metrics.Enum("kind", "resolve inbox dispatch send retry query reconcile"), channel),
		unresolved: s.Gauge("unresolved", "需要查证或恢复的通知目标当前存量。", channel,
			metrics.Enum("reason", "unknown pending recovering")),
		inbox: s.Histogram("inbox_duration_seconds", "接管至入箱的实际时长，含 2 秒桶。",
			[]float64{.001, .005, .01, .05, .1, .25, .5, 1, 1.5, 2, 2.5, 5, 10, 30, 60},
			metrics.Enum("result", "ok error")),
		dispatch: s.Histogram("dispatch_delay_seconds", "计划可发至首次实际发送的时长，含 5 秒桶。",
			nil, channel, metrics.Enum("result", "ok error timeout")),
		merged: s.Counter("merged_members", "合并发送节省的物理发送总数。", channel),
		calls: s.Counter("internal_calls", "内部服务调用的授权结果。",
			metrics.Enum("caller", "rule alarm notify-egress unknown"), metrics.Enum("method", methods),
			metrics.Enum("result", "allowed denied")),
		integrity: s.Counter("integrity_failures", "意图、凭据、证据和授权代次异常次数。",
			metrics.Enum("stage", "digest credential evidence orphan epoch")),
		sli: s.Counter("sli", "按合格目标首次结算的 2 秒入箱和 5 秒外发调度 SLI，超时计坏。",
			metrics.Enum("objective", "inbox dispatch"), metrics.Enum("result", "good bad")),
		batchTargets: s.Gauge("batch_targets", "按首次尝试批次去重的已完成请求目标数，未知保留在相应分母。",
			channel, metrics.Enum("objective", "acceptance delivery receipt_coverage read"),
			metrics.Enum("role", "success eligible")),
		batchTime:  s.Gauge("batch_scan_timestamp_seconds", "最近一次完整统计通知批次的完成时刻。"),
		partitions: s.Gauge("future_partitions", "所有月分区表共有的连续未来完整月数。"),
	}
}

func channelName(channel string) string {
	return strings.TrimPrefix(channel, "CHANNEL_TYPE_")
}

// Request 记录一件请求的受理结果，重复与首轮接管分别统计。
func (m *Metrics) Request(ctx context.Context, source, result string) {
	if m != nil {
		m.requests.Inc(ctx, strings.TrimPrefix(source, "NOTIFICATION_SOURCE_"), result)
	}
}

// Target 记录状态迁移，不通过累计迁移数推断终端送达率。
func (m *Metrics) Target(ctx context.Context, channel, state, reason string) {
	if m != nil {
		m.targets.Inc(ctx, channelName(channel), strings.TrimPrefix(state, "NOTIFICATION_STATE_"), reason)
	}
}

// Attempt 按物理尝试记录一次协议结果，报告重试不重复计算。
func (m *Metrics) Attempt(ctx context.Context, channel, operation, result string) {
	if m != nil {
		m.attempts.Inc(ctx, channelName(channel), strings.TrimPrefix(operation, "DISPATCH_OPERATION_"),
			strings.TrimPrefix(result, "DISPATCH_RESULT_"))
	}
}

// Receipt 记录回证校验或结果合并结论。
func (m *Metrics) Receipt(ctx context.Context, channel, result string) {
	if m != nil {
		m.receipts.Inc(ctx, channelName(channel), result)
	}
}

// Ready 更新可调度工作水位。明确延后至未来的目标不计入当前等待。
func (m *Metrics) Ready(kind, channel string, age time.Duration) {
	if m != nil {
		m.ready.Set(max(age, 0).Seconds(), kind, channelName(channel))
	}
}

// Unresolved 更新一个渠道的待核实存量，完成扫描时也应更新已归零的组合。
func (m *Metrics) Unresolved(channel, reason string, n int) {
	if m != nil {
		m.unresolved.Set(float64(n), channelName(channel), reason)
	}
}

// Inbox 记录接管到实际入箱的耗时；达标判定由 SLI 接收。
func (m *Metrics) Inbox(ctx context.Context, result string, d time.Duration) {
	if m != nil {
		m.inbox.Observe(ctx, d.Seconds(), result)
	}
}

// Dispatch 记录到首次物理写出的时延，仅包含已经开始的目标。
func (m *Metrics) Dispatch(ctx context.Context, channel, result string, d time.Duration) {
	if m != nil {
		m.dispatch.Observe(ctx, d.Seconds(), channelName(channel), result)
	}
}

// Merged 记录一次合并节省的物理发送数。
func (m *Metrics) Merged(ctx context.Context, channel string, saved int) {
	if m != nil {
		m.merged.Add(ctx, int64(saved), channelName(channel))
	}
}

// InternalCall 是鉴权回调，未登记的调用身份不作为标签原值输出。
func (m *Metrics) InternalCall(caller, method, result string) {
	if m != nil {
		if _, short, ok := strings.CutLast(method, "/"); ok {
			method = short
		}
		if caller != "rule" && caller != "alarm" && caller != "notify-egress" {
			caller = "unknown"
		}
		m.calls.Inc(context.Background(), caller, method, result)
	}
}

// Integrity 记录核验不一致，触发独立的安全通知路径。
func (m *Metrics) Integrity(ctx context.Context, stage string) {
	if m != nil {
		m.integrity.Inc(ctx, stage)
	}
}

// SLI 只在目标持久化抢到首次结算权后调用，逾期且仍未发送也须计坏。
func (m *Metrics) SLI(ctx context.Context, objective string, good bool) {
	if m == nil {
		return
	}
	result := "bad"
	if good {
		result = "good"
	}
	m.sli.Inc(ctx, objective, result)
}

// FuturePartitions 更新所有受管表都已具备的连续未来完整月数。
func (m *Metrics) FuturePartitions(n int) {
	if m != nil {
		m.partitions.Set(float64(n))
	}
}

// BatchResult 按同一统计批次报告达标数与分母，空分母不伪造成功率。
func (m *Metrics) BatchResult(channel, objective string, successes, eligible int64) {
	if m == nil || successes < 0 || successes > eligible {
		return
	}
	m.batchTargets.Set(float64(successes), channelName(channel), objective, "success")
	m.batchTargets.Set(float64(eligible), channelName(channel), objective, "eligible")
}

// BatchScanned 在全部渠道和目标都更新后标记成功扫描时间，便于选主交接时过滤旧值。
func (m *Metrics) BatchScanned(at time.Time) {
	if m != nil && !at.IsZero() {
		m.batchTime.Set(float64(at.Unix()))
	}
}
