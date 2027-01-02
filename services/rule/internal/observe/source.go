package observe

import (
	"context"
	"strings"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// Reason 是处理暂停或需要核对的原因。标签由 reasonNames 生成，新增常量时编译期就有对应的位置，不会归入 other。
type Reason int

// 目录证据、历史断档、来源核对和后台任务的暂停原因。
const (
	ScopeUnavailable Reason = iota
	VersionUnsupported
	AlarmHistoryGap
	TimerProofExpired
	CronHistoryGap
	SourceBacklog
	SourceStalled
	SourceCheck
	SourceDeadLetter
	SourceWrite
	ArchiveCapacity
	OrphanReference
	WorkerRetry
	reasonCount
)

var reasonNames = [reasonCount]string{
	ScopeUnavailable:   "scope",
	VersionUnsupported: "version",
	AlarmHistoryGap:    "ALARM_HISTORY_GAP",
	TimerProofExpired:  "TIMER_PROOF_EXPIRED",
	CronHistoryGap:     "CRON_HISTORY_GAP",
	SourceBacklog:      "SOURCE_BACKLOG",
	SourceStalled:      "SOURCE_STALLED",
	SourceCheck:        "SOURCE_CHECK",
	SourceDeadLetter:   "SOURCE_DEAD_LETTER",
	SourceWrite:        "SOURCE_WRITE",
	ArchiveCapacity:    "ARCHIVE_CAPACITY",
	OrphanReference:    "ORPHAN_REFERENCE",
	WorkerRetry:        "WORKER_RETRY",
}

// String 返回指标标签和日志使用的名称。
func (r Reason) String() string { return reasonNames[r] }

// GapReason 是登记来源缺口的原因，名称同时写入进度表与设备缺口表。
type GapReason int

// 上报没有参与判断、代理丢失数据、流被更换时登记的原因。
const (
	GapDeadLetter GapReason = iota
	GapIsolated
	GapFrameCorrupt
	GapFrameLost
	GapRetention
	GapMissingProof
	GapBrokerLoss
	GapFilteredRetention
	GapStreamReplaced
	GapUnlocatedLoss
	GapSourceRetired
	gapCount
)

var gapNames = [gapCount]string{
	GapDeadLetter:        "DEAD_LETTER",
	GapIsolated:          "ISOLATED",
	GapFrameCorrupt:      "FRAME_CORRUPT",
	GapFrameLost:         "FRAME_LOST",
	GapRetention:         "RETENTION",
	GapMissingProof:      "MISSING_PROOF",
	GapBrokerLoss:        "BROKER_LOSS",
	GapFilteredRetention: "FILTERED_RETENTION",
	GapStreamReplaced:    "STREAM_REPLACED",
	GapUnlocatedLoss:     "UNLOCATED_LOSS",
	GapSourceRetired:     "SOURCE_RETIRED",
}

// String 返回落库和指标标签使用的名称。
func (r GapReason) String() string { return gapNames[r] }

// 来源缺口的影响范围。
const (
	// GapDevice 只影响一台设备的窗口。
	GapDevice = "device"
	// GapPartition 认不出设备，影响整个分区的窗口。
	GapPartition = "partition"
	// GapStream 是 DOMAIN 或 TIMERS 的丢失，不影响窗口，由各自的对账补齐。
	GapStream = "stream"
)

// sourceMetrics 反映规则来源的缺口、重新计时与封存。
type sourceMetrics struct {
	gaps, resumes metrics.Counter
	sealed        *prometheus.GaugeVec
}

func newSourceMetrics(reg prometheus.Registerer, s metrics.Scope) sourceMetrics {
	operators := []string{
		string(ruleengine.Hold), string(ruleengine.Quiet), string(ruleengine.LastInPeriod),
		string(ruleengine.Consecutive), string(ruleengine.CountIn), string(ruleengine.Change),
		string(ruleengine.Missing), string(ruleengine.Offline),
	}
	m := sourceMetrics{
		gaps: s.Counter("source_gaps", "已登记的来源缺口数。",
			metrics.Enum("scope", GapDevice+" "+GapPartition+" "+GapStream),
			metrics.Enum("reason", strings.Join(gapNames[:], " "))),
		resumes: s.Counter("source_resumes", "跨越来源缺口后重新计时的窗口数。离线窗口只计核对后取消的。",
			metrics.Enum("operator", strings.Join(operators, " "))),
		// 流名随分区数变化，不能预先枚举，因此只为封存的来源产生序列。
		sealed: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "rule", Name: "source_sealed",
			Help: "已封存、处理结果不能登记的来源，取值恒为 1，解除封存后序列消失。",
		}, []string{"stream", "durable"}),
	}
	if reg != nil {
		reg.MustRegister(m.sealed)
	}
	return m
}

// SourceGap 在登记提交后累计缺口数。
func (m *Metrics) SourceGap(ctx context.Context, scope string, reason GapReason, n int) {
	if m != nil {
		m.source.gaps.Add(ctx, int64(n), scope, reason.String())
	}
}

// SourceResumed 记录一个窗口因来源缺口重新计时。
func (m *Metrics) SourceResumed(ctx context.Context, operator ruleengine.Operator) {
	if m != nil {
		m.source.resumes.Inc(ctx, string(operator))
	}
}

// SourceSealed 更新一条来源是否封存。
func (m *Metrics) SourceSealed(stream, durable string, sealed bool) {
	switch {
	case m == nil:
	case sealed:
		m.source.sealed.WithLabelValues(stream, durable).Set(1)
	default:
		m.source.sealed.DeleteLabelValues(stream, durable)
	}
}
