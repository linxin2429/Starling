// Package natsinit 初始化与校验服务启动所依赖的 NATS JetStream 资源（MQ-11）：
//
//   - stream：DOMAIN、AUDIT、DLQ、TASKS 与 EVENTS 各分区，定义唯一来源为 pkg/mq；
//   - KV bucket：选主租约 bucket，名称与参数唯一来源为 pkg/leader 默认配置（leader.EnsureBucket）。
//
// 部署时按环境指定副本数、分区数与 EVENTS 每分区容量；subject、保留策略、Discard、存储、MaxAge、去重窗口保持 pkg/mq 的标准值，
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

// Events 为 EVENTS 流的部署参数。分区数与服务使用同一份 nats.partitions 约定。
type Events struct {
	Partitions int
	MaxBytes   int64
}

// Validate 校验分区与容量，防止漏建状态流或误把容量改为无限。
func (e Events) Validate() error {
	if e.Partitions < 1 || e.Partitions > 1024 {
		return fmt.Errorf("natsinit: nats.partitions 须在 1～1024 之间，实际 %d", e.Partitions)
	}
	if e.MaxBytes <= 0 {
		return errors.New("natsinit: events_max_bytes 必须为正")
	}
	return nil
}

// Streams 返回需要预建的标准 stream。容量参数仅作用于 EVENTS。
func Streams(replicas int, events Events) []jetstream.StreamConfig {
	o := mq.StreamOptions{Replicas: replicas}
	streams := make([]jetstream.StreamConfig, 0, 4+events.Partitions)
	streams = append(streams, mq.DomainStream(o), mq.AuditStream(o), mq.DLQStream(o), mq.TasksStream(o))
	o.MaxBytes = events.MaxBytes
	for p := range events.Partitions {
		streams = append(streams, mq.EventsStream(p, o))
	}
	return streams
}

// Bucket 返回选主租约 bucket 的配置：名称与 TTL 取 pkg/leader 默认值，只按 replicas 调整副本数。
func Bucket(replicas int) leader.Config {
	return leader.Config{Bucket: leader.DefaultBucket, TTL: leader.DefaultTTL, Replicas: replicas}
}

// Init 幂等地创建或更新标准 stream，并确保租约 bucket 存在。已存在的 bucket 不做修改，
// 参数（TTL、删除标记）不一致时报错。返回每个资源的结果与汇总错误。
func Init(ctx context.Context, js jetstream.JetStream, replicas int, events Events) ([]Result, error) {
	if err := ValidateReplicas(replicas); err != nil {
		return nil, err
	}
	if err := events.Validate(); err != nil {
		return nil, err
	}
	streams := Streams(replicas, events)
	results := make([]Result, 0, len(streams)+1)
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
func Status(ctx context.Context, js jetstream.JetStream, events Events) ([]Result, error) {
	if err := events.Validate(); err != nil {
		return nil, err
	}
	streams := Streams(1, events)
	results := make([]Result, 0, len(streams)+1)
	for i := range streams {
		results = append(results, Result{
			Kind: KindStream, Name: streams[i].Name, Err: verifyStream(ctx, js, &streams[i]),
		})
	}
	b := Bucket(1)
	_, err := leader.VerifyBucket(ctx, js, b)
	results = append(results, Result{Kind: KindKV, Name: b.Bucket, Err: err})
	return results, joinErrors(results)
}

// verifyStream 补充部署侧的容量检查。服务启动校验的 mq.VerifyStreams 不比较 MaxBytes。
func verifyStream(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) error {
	if err := mq.VerifyStreams(ctx, js, *want); err != nil || want.MaxBytes <= 0 {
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
