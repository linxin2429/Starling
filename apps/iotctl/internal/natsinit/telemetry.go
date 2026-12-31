package natsinit

import (
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

// TelemetryPlan 是遥测日志的部署容量（遥测日志设计 §7.2）。默认不启用，MaxBytes 会预留磁盘。
// 启用后须一直保持启用，暂停使用遥测日志时关闭 KV 中的开关。
type TelemetryPlan struct {
	Enabled bool `koanf:"enabled"`
	// RawMaxBytes 是每个原始日志分区的容量，决定 processor 停顿时能缓冲多久。
	RawMaxBytes int64 `koanf:"raw_max_bytes"`
	// LogMaxBytes 是每个标准化日志分区的容量，决定最慢的读者停机时能缓冲多久。
	LogMaxBytes int64 `koanf:"log_max_bytes"`
	// RetryMaxBytes 是三个读者共用的重试流容量。
	RetryMaxBytes int64 `koanf:"retry_max_bytes"`
	// StateMaxBytes 是 KV 的容量。每个键只留最新值，条目数约为分区数的 4 倍。
	StateMaxBytes int64 `koanf:"state_max_bytes"`
}

// DefaultTelemetryPlan 按本地单副本环境给出容量，八分区合计约 1.6 GiB。
func DefaultTelemetryPlan() TelemetryPlan {
	return TelemetryPlan{
		RawMaxBytes: 64 << 20, LogMaxBytes: 128 << 20, RetryMaxBytes: 64 << 20, StateMaxBytes: 16 << 20,
	}
}

func (p Plan) telemetryStreams(replicas int) ([]jetstream.StreamConfig, error) {
	t := p.Telemetry
	if !t.Enabled {
		return nil, nil
	}
	if p.P3.SourceEpoch == "" {
		return nil, errors.New("natsinit: 启用遥测日志需要 p3.source_epoch")
	}
	if err := mq.CheckTelemetryPartitions(p.Partitions); err != nil {
		return nil, fmt.Errorf("natsinit: %w", err)
	}
	opts := func(size int64) mq.StreamOptions { return mq.StreamOptions{Replicas: replicas, MaxBytes: size} }
	return mq.TelemetryStreams(p.Partitions,
		opts(t.RawMaxBytes), opts(t.LogMaxBytes), opts(t.RetryMaxBytes), opts(t.StateMaxBytes)), nil
}

// telemetryBindings 返回三个读者的重试消费者。两级日志使用临时的有序消费者，不预先创建。
// 服务端不限投递次数，次数由读者记录。
func (p Plan) telemetryBindings() []binding {
	if !p.Telemetry.Enabled {
		return nil
	}
	names := telemetry.RequiredReaders()
	rows := make([]binding, len(names))
	for i, name := range names {
		spec := telemetry.RetrySpec(name, p.Partitions)
		rows[i] = binding{
			mq.StreamTelemetryRetry, spec.Durable, spec.MaxAckPending, -1, int(spec.AckWait / time.Second),
			spec.FilterSubjects,
		}
	}
	return rows
}

func telemetryStream(name string) bool {
	_, _, ok := mq.ParseTelemetryStream(name)
	return ok || name == mq.StreamTelemetryRetry || name == mq.StreamTelemetryState
}

// orderedReader 识别日志上的临时有序消费者。日志按位置裁剪，它们不影响保留，也不抢占消息。
func orderedReader(stream string, c *jetstream.ConsumerConfig) bool {
	_, _, ok := mq.ParseTelemetryStream(stream)
	return ok && c.Durable == "" && c.AckPolicy == jetstream.AckNonePolicy
}
