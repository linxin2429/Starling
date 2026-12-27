// Package natsinit 初始化与校验服务启动所依赖的 NATS JetStream 资源（MQ-11）：
//
//   - stream：DOMAIN、AUDIT、DLQ、TASKS、TIMERS、SCRIPT_RETRY 与 UPLINK、EVENTS、TRACE 各分区，定义唯一来源为 pkg/mq；
//   - KV bucket：选主租约 bucket，名称与参数唯一来源为 pkg/leader 默认配置（leader.EnsureBucket）。
//
// 部署时按环境指定副本数、分区数与业务流容量；subject、保留策略、Discard、存储、MaxAge、去重窗口保持 pkg/mq 的标准值，
// 与服务启动时 mq.VerifyStreams 的比对范围一致。服务收紧 NATS 授权后不再具备建流权限，因此这些资源须由部署预建。
package natsinit

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
)

// MaxReplicas 是 JetStream 允许的最大副本数。
const MaxReplicas = 5

// 资源类型。
const (
	// KindStream 表示 JetStream stream。
	KindStream = "stream"
	// KindKV 表示 KV bucket。
	KindKV = "kv"
)

// Result 是单个资源的处理结果。
type Result struct {
	// Kind 为资源类型：stream 或 kv。
	Kind string
	// Name 为 stream 或 bucket 名称。
	Name string
	// Subjects 与 MaxBytes 在 status 校验通过后给出已经核实的流配置。
	Subjects []string
	MaxBytes int64
	// Err 为失败原因；nil 表示已就绪。
	Err error
}

// ValidateReplicas 校验副本数在 1～MaxReplicas 之内。
func ValidateReplicas(replicas int) error {
	if replicas < 1 || replicas > MaxReplicas {
		return fmt.Errorf("natsinit: 副本数 %d 非法（应在 1～%d 之内）", replicas, MaxReplicas)
	}
	return nil
}

// Plan 是业务流的分区和容量计划。预算按单份副本计算，UPLINK、EVENTS、TRACE 按每个分区配置。
type Plan struct {
	Partitions          int
	BudgetBytes         int64
	DomainMaxBytes      int64
	AuditMaxBytes       int64
	DLQMaxBytes         int64
	TasksMaxBytes       int64
	EventsMaxBytes      int64
	UplinkMaxBytes      int64
	TraceMaxBytes       int64
	TimersMaxBytes      int64
	ScriptRetryMaxBytes int64
}

// Validate 校验分区和容量，防止漏建状态流、误设无限容量或超额分配。
func (p Plan) Validate() error {
	if p.Partitions < 1 || p.Partitions > 1024 {
		return fmt.Errorf("natsinit: nats.partitions 须在 1～1024 之间，实际 %d", p.Partitions)
	}
	if p.BudgetBytes <= 0 {
		return errors.New("natsinit: stream_budget_bytes 必须为正")
	}
	remaining := p.BudgetBytes
	for _, limit := range []struct {
		key          string
		bytes, count int64
	}{
		{"domain_max_bytes", p.DomainMaxBytes, 1},
		{"audit_max_bytes", p.AuditMaxBytes, 1},
		{"dlq_max_bytes", p.DLQMaxBytes, 1},
		{"tasks_max_bytes", p.TasksMaxBytes, 1},
		{"events_max_bytes", p.EventsMaxBytes, int64(p.Partitions)},
		{"uplink_max_bytes", p.UplinkMaxBytes, int64(p.Partitions)},
		{"trace_max_bytes", p.TraceMaxBytes, int64(p.Partitions)},
		{"timers_max_bytes", p.TimersMaxBytes, 1},
		{"script_retry_max_bytes", p.ScriptRetryMaxBytes, 1},
	} {
		if limit.bytes <= 0 {
			return fmt.Errorf("natsinit: %s 必须为正", limit.key)
		}
		// 先除后乘，避免错误配置的分区容量引起整数溢出。
		if limit.bytes > remaining/limit.count {
			return fmt.Errorf("natsinit: 业务流容量合计超过单副本预算 stream_budget_bytes=%d", p.BudgetBytes)
		}
		remaining -= limit.bytes * limit.count
	}
	return nil
}

// Streams 返回需预建的标准 stream，容量和副本数以外的参数沿用 pkg/mq。
func Streams(replicas int, plan Plan) []jetstream.StreamConfig {
	options := func(limit int64) mq.StreamOptions {
		return mq.StreamOptions{Replicas: replicas, MaxBytes: limit}
	}
	streams := make([]jetstream.StreamConfig, 0, 6+3*plan.Partitions)
	streams = append(streams,
		mq.DomainStream(options(plan.DomainMaxBytes)), mq.AuditStream(options(plan.AuditMaxBytes)),
		mq.DLQStream(options(plan.DLQMaxBytes)), mq.TasksStream(options(plan.TasksMaxBytes)),
		mq.TimerStream(options(plan.TimersMaxBytes)), mq.ScriptRetryStream(options(plan.ScriptRetryMaxBytes)),
	)
	for p := range plan.Partitions {
		streams = append(streams, mq.UplinkStream(p, options(plan.UplinkMaxBytes)),
			mq.EventsStream(p, options(plan.EventsMaxBytes)), mq.TraceStream(p, options(plan.TraceMaxBytes)))
	}
	return streams
}

// Bucket 返回选主租约 bucket 的配置：名称与 TTL 取 pkg/leader 默认值，只按 replicas 调整副本数。
func Bucket(replicas int) leader.Config {
	return leader.Config{Bucket: leader.DefaultBucket, TTL: leader.DefaultTTL, Replicas: replicas}
}

// Init 幂等地创建或更新标准 stream，并确保租约 bucket 存在。已存在的 bucket 不做修改，
// 参数（TTL、删除标记）不一致时报错。全量预检失败时只返回有风险的流，未执行的资源不报告就绪。
func Init(ctx context.Context, js jetstream.JetStream, replicas int, plan Plan) ([]Result, error) {
	if err := ValidateReplicas(replicas); err != nil {
		return nil, err
	}
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	streams := Streams(replicas, plan)
	results := make([]Result, 0, len(streams)+1)
	// 先完整预检，避免后面的流超限时前面的流或 bucket 已被修改。
	for i := range streams {
		if err := mq.CheckStreamUpdate(ctx, js, streams[i]); err != nil {
			results = append(results, Result{Kind: KindStream, Name: streams[i].Name, Err: err})
		}
	}
	if len(results) > 0 {
		return results, fmt.Errorf("natsinit: 预检失败，未修改任何资源: %w", joinErrors(results))
	}
	for i := range streams {
		results = append(results, Result{
			Kind: KindStream, Name: streams[i].Name, Err: mq.EnsureStreams(ctx, js, streams[i]),
		})
	}
	b := Bucket(replicas)
	_, err := leader.EnsureBucket(ctx, js, b)
	results = append(results, Result{Kind: KindKV, Name: b.Bucket, Err: err})
	return results, joinErrors(results)
}

// Status 只校验标准 stream 的关键参数与租约 bucket 的 TTL、删除标记设置，不创建也不修改。
// 副本数不参与比对（与服务启动校验一致）。
func Status(ctx context.Context, js jetstream.JetStream, plan Plan) ([]Result, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	streams := Streams(1, plan)
	results := make([]Result, 0, len(streams)+1)
	for i := range streams {
		stream := &streams[i]
		res := Result{Kind: KindStream, Name: stream.Name, Err: verifyStream(ctx, js, stream)}
		if res.Err == nil {
			res.Subjects, res.MaxBytes = stream.Subjects, stream.MaxBytes
		}
		results = append(results, res)
	}
	b := Bucket(1)
	_, err := leader.VerifyBucket(ctx, js, b)
	results = append(results, Result{Kind: KindKV, Name: b.Bucket, Err: err})
	return results, joinErrors(results)
}

// verifyStream 补充部署侧的容量检查。服务启动校验的 mq.VerifyStreams 不比较 MaxBytes。
func verifyStream(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	if err := mq.VerifyStreams(ctx, js, *want); err != nil {
		return err
	}
	s, err := js.Stream(ctx, want.Name)
	if err != nil {
		return fmt.Errorf("natsinit: 读取 %s 容量: %w", want.Name, err)
	}
	if got := s.CachedInfo().Config.MaxBytes; got != want.MaxBytes {
		return fmt.Errorf("%w: %s MaxBytes 期望 %d，实际 %d", mq.ErrStreamMismatch, want.Name, want.MaxBytes, got)
	}
	return nil
}

func joinErrors(results []Result) error {
	errs := make([]error, 0, len(results))
	for _, r := range results {
		if r.Err != nil {
			errs = append(errs, r.Err)
		}
	}
	return errors.Join(errs...)
}
