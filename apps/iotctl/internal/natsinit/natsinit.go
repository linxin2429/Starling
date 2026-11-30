// Package natsinit 初始化与校验服务启动所依赖的 NATS JetStream 资源（MQ-11）：
//
//   - stream：DOMAIN、AUDIT、DLQ，定义唯一来源为 pkg/mq（DomainStream / AuditStream / DLQStream）；
//   - KV bucket：选主租约 bucket，名称与参数唯一来源为 pkg/leader 默认配置（leader.EnsureBucket）。
//
// 部署时只允许调整副本数；subject、保留策略、Discard、存储、MaxAge、去重窗口保持 pkg/mq 的标准值，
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

// Streams 返回需要预建的标准 stream（DOMAIN、AUDIT、DLQ），只按 replicas 调整副本数。
func Streams(replicas int) []jetstream.StreamConfig {
	o := mq.StreamOptions{Replicas: replicas}
	return []jetstream.StreamConfig{mq.DomainStream(o), mq.AuditStream(o), mq.DLQStream(o)}
}

// Bucket 返回选主租约 bucket 的配置：名称与 TTL 取 pkg/leader 默认值，只按 replicas 调整副本数。
func Bucket(replicas int) leader.Config {
	return leader.Config{Bucket: leader.DefaultBucket, TTL: leader.DefaultTTL, Replicas: replicas}
}

// Init 幂等地创建或更新标准 stream，并确保租约 bucket 存在。已存在的 bucket 不做修改，
// 参数（TTL、删除标记）不一致时报错。返回每个资源的结果与汇总错误。
func Init(ctx context.Context, js jetstream.JetStream, replicas int) ([]Result, error) {
	if err := ValidateReplicas(replicas); err != nil {
		return nil, err
	}
	streams := Streams(replicas)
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
func Status(ctx context.Context, js jetstream.JetStream) ([]Result, error) {
	streams := Streams(1)
	results := make([]Result, 0, len(streams)+1)
	for i := range streams {
		results = append(results, Result{
			Kind: KindStream, Name: streams[i].Name, Err: mq.VerifyStreams(ctx, js, streams[i]),
		})
	}
	b := Bucket(1)
	_, err := leader.VerifyBucket(ctx, js, b)
	results = append(results, Result{Kind: KindKV, Name: b.Bucket, Err: err})
	return results, joinErrors(results)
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
