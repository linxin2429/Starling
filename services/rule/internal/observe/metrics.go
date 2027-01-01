// Package observe 分别记录规则求值、持久决定、交付、订阅和归档的可核实进度。
package observe

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/quota"
)

// Metrics 在服务装配时创建，计算内核不依赖注册表。
type Metrics struct {
	candidates, engine, late, decision, first          metrics.Histogram
	decisions, states, scopeGaps, blocked, sli         metrics.Counter
	checks, repairs, actions, attempts, cleanup, guard metrics.Counter
	quotaRejections                                    metrics.Counter
	scopeLag, pending, oldest, partitions              metrics.Gauge
	archiveBytes, archiveReserved, archiveGaps         metrics.Gauge
	sink                                               sinkMetrics
	sub                                                subscriptionMetrics
	source                                             sourceMetrics
}

// New 创建每个进程的规则指标。直方图的标签组合与桶数一起受 OBS-12 限制。
func New(reg prometheus.Registerer) *Metrics {
	s := metrics.NewScope(reg, "rule")
	source := metrics.Enum("source", "property event status command alarm security cron manual webhook aggregate")
	action := metrics.Enum("kind", "command alarm notify sink subscription topic scene toggle delay script aggregate")
	result := metrics.Enum("result", "ok timeout error")
	outcome := metrics.Enum("result", "accepted succeeded failed unknown expired denied skipped pending")
	pending := metrics.Enum("kind", "wait signal grant receipt archive repair cleanup unknown cron risk")
	return &Metrics{
		quotaRejections: s.Counter("quota_rejections", "因租户套餐限额拒绝的新建请求数。",
			metrics.Enum("quota", quota.RulesPerTenant+" "+quota.SubscriptionsPerTenant)),
		candidates: s.Histogram("engine_candidates", "索引命中的候选绑定数，含零候选和高扇出。",
			[]float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000}, source),
		engine: s.Histogram("engine_duration_seconds", "规则各阶段耗时，细分 1 毫秒以下的本地匹配。",
			[]float64{.00001, .00005, .0001, .0005, .001, .0025, .005, .01, .05, .1, .25, .5, 1, 2, 5},
			metrics.Enum("stage", "match freeze step resume")),
		decisions: s.Counter("engine_decisions", "规则内核各分支判定次数。",
			metrics.Enum("kind", "filter predicate stateful wait action"),
			metrics.Enum("result", "matched filtered unknown conflict delayed rejected error")),
		states: s.Counter("engine_state", "状态投影读取、修复和版本冲突次数。",
			metrics.Enum("operation", "read write repair"),
			metrics.Enum("result", "ok missed conflict error")),
		late: s.Histogram("engine_late_seconds", "观测时间晚于业务截止的时长。",
			nil, metrics.Enum("kind", "sample timer delivery")),
		scopeLag: s.Gauge("scope_lag_seconds", "本副本最老未核对的活动范围时长。"),
		scopeGaps: s.Counter("scope_gaps", "设备范围变化不连续次数。",
			metrics.Enum("reason", "truncated sequence regression version invalid")),
		blocked: s.Counter("catalog_blocked", "目录、历史或来源证据不足导致处理暂停的次数。",
			metrics.Enum("reason", strings.Join(reasonNames[:], " "))),
		decision: s.Histogram("decision_seconds", "接收到首个确定结果的耗时，含 0.5 秒桶。", nil, source, result),
		first: s.Histogram("first_dispatch_seconds", "就绪到首次派发的耗时，含 2 秒桶。",
			[]float64{.001, .01, .1, .25, .5, 1, 1.5, 2, 2.5, 5, 10, 30}, action, result),
		sli: s.Counter("sli", "每件合法输入、就绪动作或订阅位置首次结算的达标次数。",
			metrics.Enum("objective", "decision dispatch index"), metrics.Enum("result", "good bad")),
		checks: s.Counter("archive_checks", "逐条核销原始执行摘要的结果次数。",
			metrics.Enum("result", "match missing conflict unknown")),
		repairs: s.Counter("archive_repairs", "按原始字节补发摘要的处理次数。",
			metrics.Enum("result", "published deferred blocked conflict error")),
		archiveBytes:    s.Gauge("archive_pending_bytes", "未核销的原始摘要总字节数。"),
		archiveReserved: s.Gauge("archive_reserved_bytes", "未核销原文预留字节上限。"),
		archiveGaps:     s.Gauge("archive_gaps", "未修复的执行归档缺口数。"),
		pending:         s.Gauge("pending", "已提交且待处理的工作数。", pending),
		oldest:          s.Gauge("pending_oldest_seconds", "按业务截止计量的最老未解决工作逾期秒数。", pending),
		actions:         s.Counter("actions", "每个逻辑动作已提交的结果次数。", action, outcome),
		attempts:        s.Counter("attempts", "下游真实调用尝试次数，含重试。", action, outcome),
		cleanup: s.Counter("cleanup_rows", "过期记录清理行数。",
			metrics.Enum("table", "decision wait action attempt archive subscription inbox outbox"),
			metrics.Enum("result", "deleted retained error")),
		guard: s.Counter("guard_rejected", "被保护机制拒绝的次数。",
			metrics.Enum("reason", "budget loop hop grant epoch deadline tenant disabled")),
		partitions: s.Gauge("future_partitions", "所有月分区表共有的连续未来完整月数。"),
		sink:       newSinkMetrics(s),
		sub:        newSubscriptionMetrics(s),
		source:     newSourceMetrics(reg, s),
	}
}

// QuotaRejected 在事务返回后记录一次拒绝，与部署容量拒绝分开。
func (m *Metrics) QuotaRejected(ctx context.Context, key string) {
	if m != nil {
		m.quotaRejections.Inc(ctx, key)
	}
}

// Candidates 按输入来源记录候选数。
func (m *Metrics) Candidates(ctx context.Context, source string, n int) {
	if m != nil {
		m.candidates.Observe(ctx, float64(n), source)
	}
}

// Engine 记录一次匹配、冻结、步进或恢复耗时。
func (m *Metrics) Engine(ctx context.Context, stage string, d time.Duration) {
	if m != nil {
		m.engine.Observe(ctx, d.Seconds(), stage)
	}
}

// EngineDecision 统计内核分支判定，同一输入可有多个分支。
func (m *Metrics) EngineDecision(ctx context.Context, kind, result string) {
	if m != nil {
		m.decisions.Inc(ctx, kind, result)
	}
}

// State 区分可重建投影的命中、冲突与修复。
func (m *Metrics) State(ctx context.Context, operation, result string) {
	if m != nil {
		m.states.Inc(ctx, operation, result)
	}
}

// Late 记录输入或到期的迟到时长。
func (m *Metrics) Late(ctx context.Context, kind string, d time.Duration) {
	if m != nil {
		m.late.Observe(ctx, d.Seconds(), kind)
	}
}

// ScopeLag 更新本副本活动范围的最老未核对时长。
func (m *Metrics) ScopeLag(age time.Duration) {
	if m != nil {
		m.scopeLag.Set(max(age, 0).Seconds())
	}
}

// ScopeGap 记录不能证明连续覆盖的设备范围增量。
func (m *Metrics) ScopeGap(ctx context.Context, reason string) {
	if m != nil {
		m.scopeGaps.Inc(ctx, reason)
	}
}

// Blocked 统计目录、历史或来源证据不足导致的暂停。
func (m *Metrics) Blocked(ctx context.Context, reason Reason) {
	if m != nil {
		m.blocked.Inc(ctx, reason.String())
	}
}

func (m *Metrics) settle(ctx context.Context, objective, result string, d, threshold time.Duration) {
	quality := "bad"
	if strings.EqualFold(result, "ok") && d >= 0 && d <= threshold {
		quality = "good"
	}
	m.sli.Inc(ctx, objective, quality)
}

// Decision 只结算合格输入的首个确定过滤或持久结果，超时未完成须以 timeout 结算一次。
func (m *Metrics) Decision(ctx context.Context, source, result string, d time.Duration) {
	if m != nil {
		m.decision.Observe(ctx, d.Seconds(), source, result)
		m.settle(ctx, "decision", result, d, 500*time.Millisecond)
	}
}

// FirstDispatch 只统计每个已就绪动作的首次派发，显式等待和重试不进入分母。
func (m *Metrics) FirstDispatch(ctx context.Context, kind, result string, d time.Duration) {
	if m != nil {
		m.first.Observe(ctx, d.Seconds(), kind, result)
		m.settle(ctx, "dispatch", result, d, 2*time.Second)
	}
}

// ArchiveCheck 记录原始摘要的核销结果，区分待查与确定冲突。
func (m *Metrics) ArchiveCheck(ctx context.Context, result string) {
	if m != nil {
		m.checks.Inc(ctx, result)
	}
}

// ArchiveRepair 记录按原记录补偿的结果，不把补偿计作执行。
func (m *Metrics) ArchiveRepair(ctx context.Context, result string) {
	if m != nil {
		m.repairs.Inc(ctx, result)
	}
}

// Archive 同步同一轮完整核销的容量及仍未修复的缺口。
func (m *Metrics) Archive(pendingBytes, reservedBytes, gaps int64) {
	if m != nil {
		m.archiveBytes.Set(float64(pendingBytes))
		m.archiveReserved.Set(float64(reservedBytes))
		m.archiveGaps.Set(float64(gaps))
	}
}

// Pending 同步一类待办的数量与最老逾期秒数。
func (m *Metrics) Pending(kind string, n int, age time.Duration) {
	if m != nil {
		m.pending.Set(float64(n), kind)
		m.oldest.Set(max(age, 0).Seconds(), kind)
	}
}

// Action 统计已提交的逻辑动作结果。
func (m *Metrics) Action(ctx context.Context, kind, result string) {
	if m != nil {
		m.actions.Inc(ctx, kind, result)
	}
}

// Attempt 统计实际尝试，包含失败恢复后的再次调用。
func (m *Metrics) Attempt(ctx context.Context, kind, result string) {
	if m != nil {
		m.attempts.Inc(ctx, kind, result)
	}
}

// Guard 统计预算、跳数和授权等主动拒绝。
func (m *Metrics) Guard(ctx context.Context, reason string) {
	if m != nil {
		m.guard.Inc(ctx, reason)
	}
}

// Cleanup 统计定期清理涉及的行数。
func (m *Metrics) Cleanup(ctx context.Context, table, result string, n int64) {
	if m != nil {
		m.cleanup.Add(ctx, n, table, result)
	}
}

// FuturePartitions 更新所有受管月表均有分区的连续未来月数。
func (m *Metrics) FuturePartitions(n int) {
	if m != nil {
		m.partitions.Set(float64(n))
	}
}
