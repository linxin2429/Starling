package service

import (
	"context"
	"errors"
	"runtime/debug"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
)

const (
	// writeAttempts 是一批记录在本地的写入次数，仍失败的个别记录才转存到重试流。
	writeAttempts = 3
	writePause    = 200 * time.Millisecond
	// mergeBatch 与 data-writer-latest 消费者的单批上限相同。
	mergeBatch = 128
)

// errPaused 表示依赖故障，读者原地等待，不推进位置，也不转存。
var errPaused = errors.New("写入依赖不可用，等待恢复")

var errDecodePanic = errors.New("解码时发生 panic")

// RecordJournal 关闭一帧的未决，由遥测日志的位置表实现。
type RecordJournal interface {
	Close(ctx context.Context, r telemetry.Record) error
}

// recordAt 是一条记录在标准化日志中的位置。
type recordAt struct {
	partition, index int
	frame            uint64
}

// frameItem 是一条解码后的记录。envelope 在主体无法识别时为空。
type frameItem struct {
	recordAt
	envelope *mq.Message
	message  ingest.Message
	slot     int // 所在帧在本批中的下标
	written  time.Time
	invalid  bool // 内容非法，重试不会改变结果
}

func (i *frameItem) failure() telemetry.Failure {
	return telemetry.Failure{Index: i.index, TenantID: i.message.TenantID, Permanent: i.invalid}
}

// decodeRecord 还原一条记录在 EVENTS 上应有的消息并解码。租户、产品与设备只取自该条记录，
// 损坏时保留能识别的主体，供登记缺口使用。
func (c Consumers) decodeRecord(ctx context.Context, at recordAt, r *eventv1.TelemetryRecord, durable string,
) frameItem {
	item := frameItem{recordAt: at}
	if cause, stack := c.Decoder.record(&item, r, durable); cause != nil && c.Logger != nil {
		c.Logger.ErrorContext(ctx, "解码遥测记录时发生 panic，转入死信", "reader", durable, "partition", at.partition,
			"frame", at.frame, "index", at.index, "panic", cause, "stack", string(stack))
	}
	return item
}

// record 填写 item，已识别的主体在解码正文之前写入，中途 panic 时仍然保留。
// panic 按非法内容处理并返回原因：重试不会改变结果，留在原处则会挡住整个分区。
func (c Decoder) record(item *frameItem, r *eventv1.TelemetryRecord, durable string) (cause any, stack []byte) {
	defer func() {
		if cause = recover(); cause != nil {
			item.message.Invalid, stack = errors.Join(ingest.ErrInvalid, errDecodePanic), debug.Stack()
		}
	}()
	msg, id, err := telemetry.Expand(item.partition, c.Partitions, r)
	item.message.Device = ingest.Device{TenantID: id.TenantID, ProductID: id.ProductID, DeviceID: id.DeviceID}
	if err != nil {
		item.message.Invalid = errors.Join(ingest.ErrInvalid, err)
	} else {
		item.envelope = msg
		if durable == WriterLatest && !item.property() {
			return nil, nil
		}
		c.Record = &ingest.Source{
			Epoch: c.SourceEpoch, Partition: int32(c.Partitions + item.partition), //nolint:gosec // 来源分区小于 1024
			Sequence: r.GetSequence(),
		}
		item.message, item.message.Invalid = c.Decode(msg, durable)
	}
	if item.message.Invalid != nil {
		item.message.Device = ingest.Device{TenantID: id.TenantID, ProductID: id.ProductID, DeviceID: id.DeviceID}
	}
	return nil, nil
}

// failures 按帧归并失败记录。
func failures(frames int, items []frameItem, failed []int) [][]telemetry.Failure {
	out := make([][]telemetry.Failure, frames)
	for _, i := range failed {
		out[items[i].slot] = append(out[items[i].slot], items[i].failure())
	}
	return out
}

func pick[T any](all []T, index []int) []T {
	out := make([]T, len(index))
	for k, i := range index {
		out[k] = all[i]
	}
	return out
}

// LatestFrames 是 data-writer-latest 的遥测日志读者，只处理属性。最新值按采样时间比较，重读没有副作用。
type LatestFrames struct {
	Consumers
	Journal RecordJournal
}

// Handle 合并若干帧的属性。其他类型的记录和损坏的帧不影响最新值，缺口由时序读者登记。
func (l LatestFrames) Handle(ctx context.Context, p int, frames []telemetry.Frame) ([][]telemetry.Failure, error) {
	var items []frameItem
	for slot := range frames {
		f := &frames[slot]
		for index, r := range f.GetRecords() {
			item := l.decodeRecord(ctx, recordAt{partition: p, index: index, frame: f.Sequence}, r, WriterLatest)
			if !item.property() {
				continue
			}
			item.slot, item.written = slot, f.Written
			items = append(items, item)
		}
	}
	failed, err := l.apply(ctx, items, writeAttempts)
	if err != nil {
		return nil, err
	}
	return failures(len(frames), items, failed), nil
}

// property 判断记录是否需要合并。主体无法识别时也算，由重试流程转入死信。
func (i *frameItem) property() bool {
	return i.envelope == nil || i.envelope.Type() == mq.CETypePropertyReported
}

func (l LatestFrames) apply(ctx context.Context, items []frameItem, attempts int) (failed []int, err error) {
	start := l.Clock.Now()
	pending := make([]int, len(items))
	for i := range items {
		pending[i] = i
	}
	for attempt := 1; len(pending) > 0; attempt++ {
		if l.Valkey.IsOpen() {
			return nil, errPaused
		}
		results := make([]ingest.Result, 0, len(pending))
		for batch := range slices.Chunk(pending, mergeBatch) {
			results = append(results, l.merge(ctx, latestItems(items, batch))...)
		}
		var again []int
		for k, r := range results {
			item := &items[pending[k]]
			switch r.Outcome {
			case ingest.Held:
				return nil, errors.Join(errPaused, r.Err)
			case ingest.Retry:
				if attempt < attempts {
					again = append(again, pending[k])
					continue
				}
				failed = append(failed, pending[k])
			case ingest.Invalid:
				item.invalid = true
				failed = append(failed, pending[k])
			default:
			}
			observeRecord(ctx, l.Consumers, WriterLatest, item, r.Outcome)
		}
		if pending = again; len(pending) > 0 {
			if err := pause(ctx, l.Consumers, attempt); err != nil {
				return nil, err
			}
		}
	}
	l.Metrics.Batch(ctx, WriterLatest, l.Clock.Since(start))
	return failed, nil
}

func latestItems(items []frameItem, index []int) []latestItem {
	out := make([]latestItem, len(index))
	for k, i := range index {
		item := &items[i]
		out[k] = latestItem{
			message: item.message, err: item.message.Invalid,
			stream: mq.PartitionStreamName(mq.StreamTelemetry, item.partition), sequence: item.frame,
		}
	}
	return out
}

func observeRecord(ctx context.Context, c Consumers, name string, item *frameItem, result ingest.Outcome) {
	elapsed := time.Duration(-1)
	if result == ingest.Written && !item.written.IsZero() {
		elapsed = max(0, c.Clock.Since(item.written))
	}
	c.Metrics.Message(ctx, name, result.String(), elapsed)
}

func pause(ctx context.Context, c Consumers, attempt int) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.Clock.After(time.Duration(attempt) * writePause):
		return nil
	}
}

// Lost 不登记缺口：最新值只取更新的上报，历史缺失由时序读者登记。
func (LatestFrames) Lost(context.Context, int, uint64, uint64) error { return nil }

// Retry 重新合并失败的记录。同一设备的先后由采样时间决定，与重试次序无关。
func (l LatestFrames) Retry(ctx context.Context, r *telemetry.Retry) ([]int, error) {
	return l.apply(ctx, l.retryItems(ctx, r, r.Items, WriterLatest), 1)
}

// Abandon 不登记缺口。最新值缺失不影响窗口，之后的上报会覆盖。
func (LatestFrames) Abandon(context.Context, *telemetry.Retry, []*eventv1.TelemetryRetryItem) error {
	return nil
}

// Replayed 没有需要更新的状态。
func (LatestFrames) Replayed(context.Context, *telemetry.Retry) error { return nil }

func (c Consumers) retryItems(
	ctx context.Context, r *telemetry.Retry, list []*eventv1.TelemetryRetryItem, durable string,
) []frameItem {
	items := make([]frameItem, len(list))
	for i, v := range list {
		at := recordAt{partition: r.Partition, index: int(v.GetIndex()), frame: r.Frame}
		items[i] = c.decodeRecord(ctx, at, v.GetRecord(), durable)
	}
	return items
}

// recordIncident 为帧内一条记录派生缺口编号。同一帧的多条记录须分别登记，流名后附下标加以区分。
func recordIncident(epoch uuid.UUID, stream string, seq int64, index int) uuid.UUID {
	return coverage.IncidentKey(epoch, stream+"/"+strconv.Itoa(index), seq)
}

// WriteSignal 记录时序读者是否有真实写入，供检查点循环判断中断是否已经恢复。
type WriteSignal struct{ written atomic.Bool }

// Take 取出并清除标记。
func (s *WriteSignal) Take() bool { return s.written.Swap(false) }

// Set 记录一次真实写入。
func (s *WriteSignal) Set() { s.written.Store(true) }
