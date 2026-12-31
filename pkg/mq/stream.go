package mq

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// 标准 stream 名称（分区流为 <前缀>_<p>，SINK 为 SINK_<分组>）。
const (
	StreamUplink         = "UPLINK"
	StreamEvents         = "EVENTS"
	StreamTrace          = "TRACE"
	StreamDomain         = "DOMAIN"
	StreamTasks          = "TASKS"
	StreamTimers         = "TIMERS"
	StreamScriptRetry    = "SCRIPT_RETRY"
	StreamNotify         = "NOTIFY"
	StreamRuleExec       = "RULE_EXEC"
	StreamIngestReceipts = "INGEST_RECEIPTS"
	StreamProcPlan       = "PROC_PLAN"
	StreamProcGuard      = "PROC_GUARD"
	StreamAudit          = "AUDIT"
	StreamSink           = "SINK"
	StreamSub            = "SUB"
	StreamDLQ            = "DLQ"
	// 遥测日志（遥测日志设计第 3 节）。StreamTelemetryRaw 与 StreamTelemetry 按分区加后缀，前者的名称以后者开头，
	// 判断流名须用 ParseTelemetryStream，不能只比较前缀。
	StreamTelemetryRaw   = "TELEMETRY_RAW"
	StreamTelemetry      = "TELEMETRY"
	StreamTelemetryRetry = "TELEMETRY_RETRY"
	StreamTelemetryState = "KV_" + BucketTelemetry
	// BucketTelemetry 是遥测日志的 KV，保存来源位置、读者名单、位置副本、归属和开关。
	BucketTelemetry = "iot_telemetry"
)

// 标准 stream 参数（MQ-06 表）。
const (
	day                          = 24 * time.Hour
	dataMaxAge                   = 24 * time.Hour
	dataDuplicates               = 2 * time.Minute
	internalDuplicates           = 10 * time.Minute
	weekMaxAge                   = 7 * day
	dlqMaxAge                    = 14 * day
	DefaultSinkMaxMsgsPerSubject = 2048
	DefaultSubMaxMsgsPerSubject  = 1_000_000
	DefaultSubMaxAge             = 3 * day
	DefaultSinkMaxAge            = 3 * day
)

// StreamOptions 是标准 stream 的部署相关参数。
type StreamOptions struct {
	// Replicas 为副本数：生产 3，开发 1（MQ-07）；0 视为 1。
	Replicas int
	// Storage 为存储类型，默认文件存储（MQ-07）。
	Storage jetstream.StorageType
	// MaxBytes 为容量上限（字节），按容量评估设置（MQ-10）；0 视为不限（-1）。
	MaxBytes int64
	// MaxAge 覆盖保留时长；0 使用该 stream 的标准值。
	MaxAge time.Duration
}

func (o StreamOptions) apply(cfg jetstream.StreamConfig) jetstream.StreamConfig {
	cfg.Replicas = max(o.Replicas, 1)
	cfg.Storage = o.Storage
	cfg.MaxBytes = -1
	if o.MaxBytes > 0 {
		cfg.MaxBytes = o.MaxBytes
	}
	if o.MaxAge > 0 {
		cfg.MaxAge = o.MaxAge
	}
	return cfg
}

// PartitionStreamName 返回分区流名称，例如 EVENTS_3。
func PartitionStreamName(prefix string, p int) string { return prefix + "_" + strconv.Itoa(p) }

// partitionNames 返回 prefix_0 … prefix_{n-1}。
func partitionNames(prefix string, partitions int) []string {
	names := make([]string, 0, max(partitions, 1))
	for p := range max(partitions, 1) {
		names = append(names, PartitionStreamName(prefix, p))
	}
	return names
}

// UplinkStreamNames 返回全部 UPLINK 分区流名称。
func UplinkStreamNames(partitions int) []string { return partitionNames(StreamUplink, partitions) }

// EventsStreamNames 返回全部 EVENTS 分区流名称。
func EventsStreamNames(partitions int) []string { return partitionNames(StreamEvents, partitions) }

// TraceStreamNames 返回全部 TRACE 分区流名称。
func TraceStreamNames(partitions int) []string { return partitionNames(StreamTrace, partitions) }

// UplinkStream 返回 UPLINK_{p}：WorkQueue，24h + MaxBytes，满时拒绝新消息，去重窗口 2m。
func UplinkStream(p int, o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: PartitionStreamName(StreamUplink, p), Description: "上行原始消息（connector → processor）",
		Subjects: []string{UplinkSubject(p), UplinkSimSubject(p)}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: dataMaxAge, Discard: jetstream.DiscardNew, Duplicates: dataDuplicates,
	})
}

// TimerStream 返回 TIMERS：WorkQueue，7d，满时拒绝新消息，去重窗口 10m。
func TimerStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamTimers, Description: "到期定时器（scheduler → 登记服务）",
		Subjects: []string{"timer.>"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: weekMaxAge, Discard: jetstream.DiscardNew, Duplicates: internalDuplicates,
	})
}

// ScriptRetryStream 返回 SCRIPT_RETRY：WorkQueue，24h，满时拒绝新消息，去重窗口 2m。
func ScriptRetryStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamScriptRetry, Description: "按脚本池延后处理的上行信封",
		Subjects: []string{"iot.scriptretry.>"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: dataMaxAge, Discard: jetstream.DiscardNew, Duplicates: dataDuplicates,
	})
}

// EventsStream 返回 EVENTS_{p}：Interest，24h + MaxBytes，满时拒绝新消息，去重窗口 2m。
func EventsStream(p int, o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: PartitionStreamName(StreamEvents, p), Description: "标准化设备事件（processor → 各消费者）",
		Subjects: []string{"iot.evt." + strconv.Itoa(p) + ".>"}, Retention: jetstream.InterestPolicy,
		MaxAge: dataMaxAge, Discard: jetstream.DiscardNew, Duplicates: dataDuplicates,
	})
}

// TraceStream 返回 TRACE_{p}：WorkQueue，24h，满时丢弃最旧消息（MQ-08），去重窗口 2m。
func TraceStream(p int, o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: PartitionStreamName(StreamTrace, p), Description: "报文与连接追踪（→ data-writer）",
		Subjects: []string{TraceSubject(p)}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: dataMaxAge, Discard: jetstream.DiscardOld, Duplicates: dataDuplicates,
	})
}

// DomainStream 返回 DOMAIN：Limits 7d，满时丢弃最旧，去重窗口 10m。
func DomainStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamDomain, Description: "领域事件（各服务 outbox relay）",
		Subjects: []string{"dom.>"}, Retention: jetstream.LimitsPolicy,
		MaxAge: weekMaxAge, Discard: jetstream.DiscardOld, Duplicates: internalDuplicates,
	})
}

// TasksStream 返回 TASKS：WorkQueue 7d，满时拒绝新消息，去重窗口 10m。
func TasksStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamTasks, Description: "服务内部任务",
		Subjects: []string{"task.>"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: weekMaxAge, Discard: jetstream.DiscardNew, Duplicates: internalDuplicates,
	})
}

// NotifyStream 返回 NOTIFY：WorkQueue 24h，满时拒绝新消息，去重窗口 10m。
func NotifyStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamNotify, Description: "通知请求（→ notify）",
		Subjects: []string{"notify.>"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: dataMaxAge, Discard: jetstream.DiscardNew, Duplicates: internalDuplicates,
	})
}

// AuditStream 返回 AUDIT：WorkQueue 7d，满时拒绝新消息，去重窗口 10m。
func AuditStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamAudit, Description: "业务审计（→ iam）",
		Subjects: []string{"audit.>"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: weekMaxAge, Discard: jetstream.DiscardNew, Duplicates: internalDuplicates,
	})
}

// SinkStream 返回 SINK_{group}：WorkQueue，按「租户 × 目标」限制积压（MaxMsgsPerSubject + DiscardNewPerSubject，MQ-09），
// 去重窗口 2m。必须显式绑定该分组的租户，空名单不能用于建流。
func SinkStream(group string, tenants []uuid.UUID, maxMsgsPerSubject int64, o StreamOptions) jetstream.StreamConfig {
	subjects := make([]string, 0, len(tenants))
	for _, t := range tenants {
		subjects = append(subjects, "sink."+idgen.Compact(t)+".>")
	}
	slices.Sort(subjects)
	if maxMsgsPerSubject <= 0 {
		maxMsgsPerSubject = DefaultSinkMaxMsgsPerSubject
	}
	return o.apply(jetstream.StreamConfig{
		Name: StreamSink + "_" + group, Description: "外部转发队列（rule-eval → rule-sink）",
		Subjects: subjects, Retention: jetstream.WorkQueuePolicy, MaxAge: DefaultSinkMaxAge,
		Discard: jetstream.DiscardNew, DiscardNewPerSubject: true, MaxMsgsPerSubject: maxMsgsPerSubject,
		Duplicates: dataDuplicates,
	})
}

// SubStream 返回 SUB：Limits，满时丢弃最旧，去重窗口 2m；保留时长按订阅配置（默认 3 天）。
func SubStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamSub, Description: "托管订阅队列",
		Subjects: []string{"sub.>"}, Retention: jetstream.LimitsPolicy,
		MaxMsgsPerSubject: DefaultSubMaxMsgsPerSubject,
		MaxAge:            DefaultSubMaxAge, Discard: jetstream.DiscardOld, Duplicates: dataDuplicates,
	})
}

// DLQStream 返回 DLQ：Limits 14d，满时丢弃最旧。去重窗口 2m 用于吸收「已转 DLQ 但 Term 失败」导致的重复死信。
func DLQStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamDLQ, Description: "死信（超过 MaxDeliver 或永久错误）",
		Subjects: []string{"dlq.>"}, Retention: jetstream.LimitsPolicy,
		MaxAge: dlqMaxAge, Discard: jetstream.DiscardOld, Duplicates: dataDuplicates,
	})
}

// StandardStreams 返回不依赖来源代次和租户清单的标准流。
// PROC_PLAN、PROC_GUARD 和 SINK 必须按部署时的显式清单另行构造。
func StandardStreams(partitions int, o StreamOptions) []jetstream.StreamConfig {
	partitions = max(partitions, 1)
	out := make([]jetstream.StreamConfig, 0, 3*partitions+10)
	for p := range partitions {
		out = append(out, UplinkStream(p, o), EventsStream(p, o), TraceStream(p, o))
	}
	return append(out,
		DomainStream(o), TasksStream(o), TimerStream(o), ScriptRetryStream(o), NotifyStream(o), AuditStream(o),
		SubStream(o), RuleExecStream(o), IngestReceiptsStream(o), DLQStream(o),
	)
}

// CheckStreamUpdate 只读检查目标流是否可安全地按计划设置容量（MQ-10）。
// 新流可以创建。既有流允许从无限容量迁入或扩容，但不能淘汰存量消息或降低已有上限。
func CheckStreamUpdate(ctx context.Context, js jetstream.JetStream, want jetstream.StreamConfig) error {
	if err := validateDeploymentStream(&want); err != nil {
		return err
	}
	s, err := js.Stream(ctx, want.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("mq: 读取 stream %s: %w", want.Name, err)
	}
	return checkUpdateLimits(s.CachedInfo(), &want)
}

func checkUpdateLimits(info *jetstream.StreamInfo, want *jetstream.StreamConfig) error {
	got := &info.Config
	switch {
	case got.Storage != want.Storage || got.Retention != want.Retention:
		return fmt.Errorf("%w: stream %s 存储类型或保留策略不兼容", ErrStreamMismatch, want.Name)
	case isConditional(want.Name) && streamDiff(want, got) != "":
		return fmt.Errorf("%w: %s 禁止原地变更来源代或条件存储语义", ErrStreamMismatch, want.Name)
	case got.Replicas > max(want.Replicas, 1):
		return fmt.Errorf("%w: %s 不能原地减少副本", ErrStreamMismatch, want.Name)
	case wouldDropSubjects(got.Subjects, want.Subjects):
		return fmt.Errorf("%w: %s 禁止移除已有 subject", ErrStreamMismatch, want.Name)
	}
	return checkMessageLimits(info, want)
}

func checkMessageLimits(info *jetstream.StreamInfo, want *jetstream.StreamConfig) error {
	got := &info.Config
	lower := got.MaxMsgsPerSubject > want.MaxMsgsPerSubject || (got.MaxMsgsPerSubject <= 0 && info.State.Msgs > 0)
	switch {
	case want.MaxMsgsPerSubject > 0 && lower:
		return fmt.Errorf("%w: %s 禁止缩小每个 subject 的条数上限", ErrStreamMismatch, want.Name)
	case want.MaxBytes > 0 && info.State.Bytes > uint64(want.MaxBytes):
		return fmt.Errorf("%w: stream %s 已用 %d 字节，超过目标 MaxBytes=%d",
			ErrStreamMismatch, want.Name, info.State.Bytes, want.MaxBytes)
	case got.MaxBytes > 0 && want.MaxBytes <= 0:
		return fmt.Errorf("%w: stream %s 不能移除已有 MaxBytes=%d", ErrStreamMismatch, want.Name, got.MaxBytes)
	case got.MaxBytes > want.MaxBytes:
		return fmt.Errorf("%w: stream %s 不能下调 MaxBytes（已有 %d，目标 %d）",
			ErrStreamMismatch, want.Name, got.MaxBytes, want.MaxBytes)
	case info.State.Msgs > 0 && want.MaxAge > 0 && (got.MaxAge == 0 || got.MaxAge > want.MaxAge):
		return fmt.Errorf("%w: stream %s 仍有消息，不能缩短 MaxAge（已有 %s，目标 %s）",
			ErrStreamMismatch, want.Name, got.MaxAge, want.MaxAge)
	}
	return nil
}

// EnsureStreams 幂等地创建或更新 stream（供 iotctl / 部署流程使用，MQ-11）；汇总全部失败后返回。
func EnsureStreams(ctx context.Context, js jetstream.JetStream, cfgs ...jetstream.StreamConfig) error {
	var errs []error
	for i := range cfgs {
		cfg := &cfgs[i]
		// 部署批量预检后可能仍有新写入，落地前重新读取该流的实际占用。
		if err := CheckStreamUpdate(ctx, js, *cfg); err != nil {
			errs = append(errs, err)
			continue
		}
		if _, err := js.CreateOrUpdateStream(ctx, *cfg); err != nil {
			errs = append(errs, fmt.Errorf("mq: 创建或更新 stream %s: %w", cfg.Name, err))
		}
	}
	return errors.Join(errs...)
}

// ErrStreamMismatch 表示 stream 不存在或关键参数与期望不一致。
var ErrStreamMismatch = errors.New("mq: stream 与期望配置不一致")

// VerifyStreams 校验 stream 存在且关键参数（subject、保留策略、Discard、存储、MaxAge、去重窗口）正确。
// 服务启动时调用，不创建也不修改 stream（MQ-11）。
func VerifyStreams(ctx context.Context, js jetstream.JetStream, cfgs ...jetstream.StreamConfig) error {
	var errs []error
	for i := range cfgs {
		want := &cfgs[i]
		s, err := js.Stream(ctx, want.Name)
		if err != nil {
			errs = append(errs, fmt.Errorf("%w: %s: %w", ErrStreamMismatch, want.Name, err))
			continue
		}
		if diff := streamDiff(want, &s.CachedInfo().Config); diff != "" {
			errs = append(errs, fmt.Errorf("%w: %s: %s", ErrStreamMismatch, want.Name, diff))
		}
	}
	return errors.Join(errs...)
}

// streamDiff 返回关键参数的差异描述；无差异返回空串。
func streamDiff(want, got *jetstream.StreamConfig) string {
	switch {
	case !sameSubjects(want.Subjects, got.Subjects):
		return fmt.Sprintf("subjects 期望 %v，实际 %v", want.Subjects, got.Subjects)
	case want.Retention != got.Retention:
		return fmt.Sprintf("retention 期望 %s，实际 %s", want.Retention, got.Retention)
	case want.Discard != got.Discard:
		return fmt.Sprintf("discard 期望 %s，实际 %s", want.Discard, got.Discard)
	case want.Storage != got.Storage:
		return fmt.Sprintf("storage 期望 %s，实际 %s", want.Storage, got.Storage)
	case want.MaxAge != got.MaxAge:
		return fmt.Sprintf("max_age 期望 %s，实际 %s", want.MaxAge, got.MaxAge)
	case want.Duplicates != got.Duplicates:
		return fmt.Sprintf("duplicates 期望 %s，实际 %s", want.Duplicates, got.Duplicates)
	case max(want.MaxMsgsPerSubject, 0) != max(got.MaxMsgsPerSubject, 0) ||
		want.DiscardNewPerSubject != got.DiscardNewPerSubject:
		return "单 subject 上限或淘汰策略不符"
	case want.DenyDelete != got.DenyDelete || want.DenyPurge != got.DenyPurge || want.AllowDirect != got.AllowDirect:
		return "删除、清理或直接读取策略不符"
	default:
		return deliveryDiff(want, got)
	}
}

func isConditional(name string) bool {
	return name == StreamProcGuard || strings.HasPrefix(name, StreamProcPlan+"_")
}

func sameSubjects(a, b []string) bool {
	if slices.Equal(a, b) {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

func wouldDropSubjects(current, next []string) bool {
	if sameSubjects(current, next) {
		return false
	}
	keep := make(map[string]struct{}, len(next))
	for _, s := range next {
		keep[s] = struct{}{}
	}
	for _, s := range current {
		if _, ok := keep[s]; !ok {
			return true
		}
	}
	return false
}

// deliveryDiff 同时约束技术流和业务流。以免发布确认成功而消息被改写、转发或提前淘汰。
func deliveryDiff(want, got *jetstream.StreamConfig) string {
	switch {
	case got.Mirror != nil || len(got.Sources) > 0 || got.SubjectTransform != nil || got.RePublish != nil:
		return "存在未登记的来源、路由变换或转发"
	case got.NoAck != want.NoAck || got.Sealed || got.AllowRollup || got.AllowMsgTTL ||
		got.AllowMsgCounter || got.AllowMsgSchedules || got.SubjectDeleteMarkerTTL > 0:
		return "确认、淘汰或写入策略不符"
	case max(want.MaxMsgs, 0) != max(got.MaxMsgs, 0) || max(want.MaxMsgSize, 0) != max(got.MaxMsgSize, 0):
		return "消息数量或单条大小限制不符"
	default:
		return ""
	}
}
