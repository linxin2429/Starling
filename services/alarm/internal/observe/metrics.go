// Package observe 记录告警信号、实例、升级和通知在各持久化边界的业务指标。
package observe

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// Metrics 由 alarm 的服务入口和后台任务共享，仅接收有界枚举、时长与数量。
type Metrics struct {
	signals, changes, decisions, timers, notifications metrics.Counter
	calls, integrity, realtime, sli                    metrics.Counter
	signalDelay, lock, members                         metrics.Histogram
	pending, partitions                                metrics.Gauge
}

// New 在应用注册表登记一次。所有按增量报警的序列在首个请求前存在。
func New(reg prometheus.Registerer) *Metrics {
	s := metrics.NewScope(reg, "alarm")
	result := metrics.Enum("result", "accepted buffered duplicate expired skipped conflict limited error")
	stage := metrics.Enum("stage", "raise clear repeat escalate dispatch close")
	const methods = "ApplySignal GetSignalResult ListInstanceChanges GetSignalTarget " +
		"ResolveOnCall CheckNotificationAuthorization"
	return &Metrics{
		signals: s.Counter("signal", "按信号种类统计持久化判定和重复、拒绝结果。",
			metrics.Enum("kind", "raise clear update"), result),
		signalDelay: s.Histogram("signal_duration_seconds", "接收有效信号至提交的时长，含 1 秒桶。", nil, result),
		sli: s.Counter("signal_sli", "首次有效信号在 1 秒内持久接管的达标与失败次数。",
			metrics.Enum("result", "good bad")),
		pending: s.Gauge("pending_age_seconds", "当前最老待办的逾期秒数，按业务截止计算。",
			metrics.Enum("kind", "release handoff gap timer bucket receipt scope")),
		lock: s.Histogram("change_counter_lock_seconds", "分配租户流水的等待和持锁时长，含 5、10 毫秒桶。",
			nil, metrics.Enum("phase", "wait hold")),
		changes: s.Counter("instance_changes", "已提交的实例变更次数。",
			metrics.Enum("change", "raise count ack handle clear close escalate update"),
			metrics.Enum("level", "1 2 3 4 5")),
		decisions: s.Counter("decisions", "告警处置和降噪决策次数。", stage,
			metrics.Enum("reason", "silent parent out_of_scope suppressed merged escalated empty_clear")),
		timers: s.Counter("timer", "计时意图登记、取消、触发及补偿次数。",
			metrics.Enum("kind", "escalate bucket handoff recover"),
			metrics.Enum("result", "scheduled canceled stale fired repaired quota_exceeded error")),
		members: s.Histogram("bucket_members", "封闭风暴桶的合格成员数，阈值 20，单组最多 1000。",
			[]float64{0, 1, 5, 10, 19, 20, 21, 50, 100, 250, 500, 750, 1000}, stage),
		notifications: s.Counter("notification", "按新修订统计通知意图处置，重投相同修订不重复计数。",
			metrics.Enum("state", "queued processing accepted delivered failed suppressed unknown partial"),
			metrics.Enum("reason", "ok no_on_call suppressed unavailable denied expired")),
		calls: s.Counter("internal_calls", "服务授权检查次数，未登记身份归入 unknown。",
			metrics.Enum("caller", "rule notify unknown"), metrics.Enum("method", methods),
			metrics.Enum("result", "allowed denied")),
		integrity: s.Counter("integrity_errors", "信号及流水完整性异常次数。",
			metrics.Enum("kind", "seq revision orphan clock digest")),
		realtime: s.Counter("realtime_errors", "提交后实时提示失败次数。",
			metrics.Enum("kind", "device platform alarm task")),
		partitions: s.Gauge("future_partitions", "所有月分区表共有的连续未来完整月数。"),
	}
}

// Signal 统计一次信号结果。只对有效首轮接管或处理失败结算延迟预算，重复查询不稀释分母。
func (m *Metrics) Signal(ctx context.Context, kind, result string, d time.Duration) {
	if m == nil {
		return
	}
	m.signals.Inc(ctx, kind, result)
	m.signalDelay.Observe(ctx, d.Seconds(), result)
	switch strings.ToLower(result) {
	case "accepted", "buffered":
		if d >= 0 && d <= time.Second {
			m.sli.Inc(ctx, "good")
			return
		}
	case "error":
	default:
		return
	}
	m.sli.Inc(ctx, "bad")
}

// Pending 用完整扫描结果更新逾期水位，无待办时传 0。
func (m *Metrics) Pending(kind string, age time.Duration) {
	if m != nil {
		m.pending.Set(max(age, 0).Seconds(), kind)
	}
}

// CounterLock 区分等待租户序号行的时间与实际持锁时间。
func (m *Metrics) CounterLock(ctx context.Context, phase string, d time.Duration) {
	if m != nil {
		m.lock.Observe(ctx, d.Seconds(), phase)
	}
}

// Change 仅在实例变更成功提交后记录对应等级。
func (m *Metrics) Change(ctx context.Context, change string, level int) {
	if m != nil {
		m.changes.Inc(ctx, change, strconv.Itoa(level))
	}
}

// Decision 记录通知前已完成的静默、抑制和合并等判定。
func (m *Metrics) Decision(ctx context.Context, stage, reason string) {
	if m != nil {
		m.decisions.Inc(ctx, stage, reason)
	}
}

// Timer 记录等待的登记或处理结果，区分过时代次。
func (m *Metrics) Timer(ctx context.Context, kind, result string) {
	if m != nil {
		m.timers.Inc(ctx, kind, result)
	}
}

// Bucket 记录本次封桶后实际有效的成员数。
func (m *Metrics) Bucket(ctx context.Context, stage string, members int) {
	if m != nil {
		m.members.Observe(ctx, float64(members), stage)
	}
}

// Notification 统计通知状态变化，缺岗可独立识别。
func (m *Metrics) Notification(ctx context.Context, state, reason string) {
	if m != nil {
		m.notifications.Inc(ctx, strings.TrimPrefix(state, "NOTIFICATION_STATE_"), reason)
	}
}

// InternalCall 供服务调用方授权器回调，使用 gRPC 方法短名。
func (m *Metrics) InternalCall(caller, method, result string) {
	if m != nil {
		if _, short, ok := strings.CutLast(method, "/"); ok {
			method = short
		}
		if caller != "rule" && caller != "notify" {
			caller = "unknown"
		}
		m.calls.Inc(context.Background(), caller, method, result)
	}
}

// Integrity 记录需要隔离和核实的事实冲突。
func (m *Metrics) Integrity(ctx context.Context, kind string) {
	if m != nil {
		m.integrity.Inc(ctx, kind)
	}
}

// RealtimeError 记录 core 发布失败，不回退已提交的实例变化。
func (m *Metrics) RealtimeError(ctx context.Context, kind string) {
	if m != nil {
		m.realtime.Inc(ctx, kind)
	}
}

// FuturePartitions 记录下一个月起所有受管表均有可用分区的连续月数。
func (m *Metrics) FuturePartitions(n int) {
	if m != nil {
		m.partitions.Set(float64(n))
	}
}
