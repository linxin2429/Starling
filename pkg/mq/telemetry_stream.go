package mq

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

// MaxTelemetryPartitions 是启用遥测日志时的分区上限。来源分区 P～2P−1 表示原始日志，而来源分区须小于 1024。
const MaxTelemetryPartitions = 512

// TelemetryRawStream 返回 TELEMETRY_RAW_{p}：Limits，不按时间过期，按处理器的来源位置裁剪，满时拒绝新帧。
// 去重窗口吸收接入节点的重试。AllowDirect 关闭，读取都由 leader 应答。
func TelemetryRawStream(p int, o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: PartitionStreamName(StreamTelemetryRaw, p), Description: "遥测原始日志（connector → processor）",
		Subjects: []string{TelemetryRawSubject(p)}, Retention: jetstream.LimitsPolicy,
		Discard: jetstream.DiscardNew, Duplicates: dataDuplicates,
	})
}

// TelemetryStream 返回 TELEMETRY_{p}：Limits，不按时间过期，按全部读者的最小位置裁剪并始终保留末帧，满时拒绝新帧。
func TelemetryStream(p int, o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: PartitionStreamName(StreamTelemetry, p), Description: "遥测标准化日志（processor → 各读者）",
		Subjects: []string{TelemetrySubject(p)}, Retention: jetstream.LimitsPolicy,
		Discard: jetstream.DiscardNew, Duplicates: dataDuplicates,
	})
}

// TelemetryRetryStream 返回 TELEMETRY_RETRY：WorkQueue，不按时间过期，满时拒绝新消息。
func TelemetryRetryStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamTelemetryRetry, Description: "遥测读者处理失败的记录",
		Subjects: []string{"iot.telretry.>"}, Retention: jetstream.WorkQueuePolicy,
		Discard: jetstream.DiscardNew, Duplicates: dataDuplicates,
	})
}

// TelemetryStateStream 返回 iot_telemetry KV 的流。每个键只留最新值，不允许回卷和删除，写入都带版本条件。
// 直接读取关闭，读者名单和位置只能从 leader 取得，否则落后的副本可能返回旧名单，裁掉新读者还没读的数据。
func TelemetryStateStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamTelemetryState, Description: "遥测日志的来源位置、读者名单与开关",
		Subjects: []string{"$KV." + BucketTelemetry + ".>"}, Retention: jetstream.LimitsPolicy,
		MaxMsgsPerSubject: 1, Discard: jetstream.DiscardNew, Duplicates: dataDuplicates, DenyDelete: true,
	})
}

// TelemetryStreams 返回遥测日志的全部流。log 与 raw 按分区分配容量。
func TelemetryStreams(partitions int, raw, log, retry, state StreamOptions) []jetstream.StreamConfig {
	out := make([]jetstream.StreamConfig, 0, 2*partitions+2)
	for p := range partitions {
		out = append(out, TelemetryRawStream(p, raw), TelemetryStream(p, log))
	}
	return append(out, TelemetryRetryStream(retry), TelemetryStateStream(state))
}

// ParseTelemetryStream 从流名取得日志类别（StreamTelemetryRaw 或 StreamTelemetry）和分区。
func ParseTelemetryStream(name string) (kind string, partition int, ok bool) {
	kind, suffix := StreamTelemetryRaw, ""
	if suffix, ok = strings.CutPrefix(name, StreamTelemetryRaw+"_"); !ok {
		kind = StreamTelemetry
		if suffix, ok = strings.CutPrefix(name, StreamTelemetry+"_"); !ok {
			return "", 0, false
		}
	}
	partition, err := strconv.Atoi(suffix)
	if err != nil || partition < 0 || partition >= MaxTelemetryPartitions || strconv.Itoa(partition) != suffix {
		return "", 0, false
	}
	return kind, partition, true
}

// CheckTelemetryPartitions 核对分区数能否同时表示两条链路的来源。
func CheckTelemetryPartitions(partitions int) error {
	if partitions < 1 || partitions > MaxTelemetryPartitions {
		return fmt.Errorf("mq: 启用遥测日志时分区数须在 1～%d 之间，实际 %d", MaxTelemetryPartitions, partitions)
	}
	return nil
}
