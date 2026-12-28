package observe

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/metrics"
)

type sinkMetrics struct {
	dispatch, attempts, authorization metrics.Counter
	oldest, budget, circuits          metrics.Gauge
	duration                          metrics.Histogram
}

func newSinkMetrics(s metrics.Scope) sinkMetrics {
	const names = "https kafka rabbitmq mqtt nats redis postgresql mysql tdengine " +
		"clickhouse elasticsearch influxdb s3 m2m"
	protocol := metrics.Enum("protocol", names)
	stage := metrics.Enum("stage", "commit publish takeover report")
	return sinkMetrics{
		dispatch: s.Counter("sink_dispatch", "逻辑派发各阶段结果次数。", stage,
			metrics.Enum("result", "ok target_full stream_full timeout error")),
		oldest: s.Gauge("sink_dispatch_oldest_seconds", "派发阶段最老待处理秒数。", stage),
		attempts: s.Counter("sink_attempts", "各外部协议的物理尝试次数。", protocol,
			metrics.Enum("result", "ok accepted failed unknown rejected timeout no_subscribers")),
		duration: s.Histogram("sink_duration_seconds", "外部协议各阶段耗时，含 1、2、5、10、30 秒桶。",
			[]float64{.01, .1, .5, 1, 2, 5, 10, 30}, protocol,
			metrics.Enum("stage", "authorize connect send confirm report")),
		budget: s.Gauge("sink_budget_ratio", "当前组各类最大预算占用比例。",
			metrics.Enum("scope", "target tenant group"), metrics.Enum("unit", "messages bytes inflight")),
		circuits:      s.Gauge("sink_circuits", "各断路状态的目标数量。", metrics.Enum("state", "closed open half_open")),
		authorization: s.Counter("sink_authorization", "授权复核的结果次数。", metrics.Enum("result", "allowed denied error")),
	}
}

// SinkDispatch 记录指针提交、发布、接管和结果回写。
func (m *Metrics) SinkDispatch(ctx context.Context, stage, result string) {
	if m != nil {
		m.sink.dispatch.Inc(ctx, stage, result)
	}
}

// SinkOldest 更新各派发阶段的最老待办年龄。
func (m *Metrics) SinkOldest(stage string, age time.Duration) {
	if m != nil {
		m.sink.oldest.Set(max(age, 0).Seconds(), stage)
	}
}

// SinkAttempt 记录协议尝试，不能推断外部结果的请求标为 unknown。
func (m *Metrics) SinkAttempt(ctx context.Context, protocol, result string) {
	if m != nil {
		m.sink.attempts.Inc(ctx, protocol, result)
	}
}

// SinkDuration 分阶段记录授权、连接、写出、确认和回写耗时。
func (m *Metrics) SinkDuration(ctx context.Context, protocol, stage string, d time.Duration) {
	if m != nil {
		m.sink.duration.Observe(ctx, d.Seconds(), protocol, stage)
	}
}

// SinkBudget 按资源和层级上报组内最大预算比例。
func (m *Metrics) SinkBudget(scope, unit string, ratio float64) {
	if m != nil {
		m.sink.budget.Set(ratio, scope, unit)
	}
}

// SinkCircuits 只上报目标数，不带目标标识。
func (m *Metrics) SinkCircuits(state string, n int) {
	if m != nil {
		m.sink.circuits.Set(float64(n), state)
	}
}

// SinkAuthorization 统计目标尝试的即时复核结果。
func (m *Metrics) SinkAuthorization(ctx context.Context, result string) {
	if m != nil {
		m.sink.authorization.Inc(ctx, result)
	}
}

type subscriptionMetrics struct {
	index                     metrics.Histogram
	pending, oldest, sessions metrics.Gauge
	gaps, requests, receipts  metrics.Counter
}

func newSubscriptionMetrics(s metrics.Scope) subscriptionMetrics {
	return subscriptionMetrics{
		index: s.Histogram("sub_index_seconds", "订阅位置从发布确认至索引校验的时长，含 2 秒桶。",
			[]float64{.001, .01, .1, .25, .5, 1, 1.5, 2, 2.5, 5, 10, 30, 60}),
		pending: s.Gauge("sub_index_pending", "等待索引校验的订阅位置数。"),
		oldest:  s.Gauge("sub_index_oldest_seconds", "最老未索引位置的等待秒数。"),
		gaps: s.Counter("sub_gaps", "确认缺失的订阅位置次数。",
			metrics.Enum("reason", "retention evicted restore epoch invalid")),
		requests: s.Counter("sub_requests", "订阅读写和长连接操作次数。",
			metrics.Enum("operation", "pull ack nack renew seek resume ticket connect disconnect release_slot"),
			metrics.Enum("result", "ok empty expired denied conflict slow error")),
		receipts: s.Counter("sub_receipts", "租约回执的判定结果次数。",
			metrics.Enum("result", "accepted duplicate expired conflict denied invalid")),
		sessions: s.Gauge("sub_sessions", "当前使用中且已授权的订阅长连接数。"),
	}
}

// SubIndex 对每个合格位置结算一次索引时延，未完成的逾期位置按 timeout 计坏。
func (m *Metrics) SubIndex(ctx context.Context, result string, d time.Duration) {
	if m != nil {
		m.sub.index.Observe(ctx, d.Seconds())
		m.settle(ctx, "index", result, d, 2*time.Second)
	}
}

// SubPending 记录索引未完成的条数和最老等待时间。
func (m *Metrics) SubPending(n int, age time.Duration) {
	if m != nil {
		m.sub.pending.Set(float64(n))
		m.sub.oldest.Set(max(age, 0).Seconds())
	}
}

// SubGap 按原因记录确有缺口的订阅位置。
func (m *Metrics) SubGap(ctx context.Context, reason string) {
	if m != nil {
		m.sub.gaps.Inc(ctx, reason)
	}
}

// SubRequest 统计可见的应用操作结果，不包含组名和应用 ID。
func (m *Metrics) SubRequest(ctx context.Context, operation, result string) {
	if m != nil {
		m.sub.requests.Inc(ctx, operation, result)
	}
}

// SubReceipt 记录回执判定，重复回执不充当新提交。
func (m *Metrics) SubReceipt(ctx context.Context, result string) {
	if m != nil {
		m.sub.receipts.Inc(ctx, result)
	}
}

// SubSessions 更新本进程订阅会话数。
func (m *Metrics) SubSessions(n int) {
	if m != nil {
		m.sub.sessions.Set(float64(n))
	}
}
