package dlq

import (
	"context"
	"slices"
	"strconv"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// logRecord 是从死信还原的一条遥测记录。
type logRecord struct {
	at   telemetry.Record
	item *eventv1.TelemetryRetryItem
}

// logged 核实遥测日志读者的死信。写回 EVENTS 会让其他读者重复处理，因此只交给原读者的重试流。
func (o ReplayOptions) logged(ctx context.Context, m *dlq.Message, epoch uuid.UUID, from time.Time, partition int,
) (proof, error) {
	h := nats.Header(m.Headers)
	_, reader := m.Consumer.Parts()
	origin := mq.PartitionStreamName(mq.StreamTelemetry, partition)
	if !slices.Contains(telemetry.RequiredReaders(), reader) || !original(m, origin) ||
		len(h[mq.HeaderTraceparent]) > 1 || o.Fence == nil || o.ValidateRecord == nil {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	source, err := telemetry.ParseSource(h.Get(telemetry.HeaderRecord))
	if err != nil || source.Last || source.Sequence == 0 {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	// original 已核对两者的规范形式。
	frame, _ := strconv.ParseInt(h.Get(mq.HeaderDLQSequence), 10, 64)
	index, _ := strconv.ParseInt(h.Get(mq.HeaderDLQIndex), 10, 32)
	item := &eventv1.TelemetryRetryItem{Index: int32(index), Record: &eventv1.TelemetryRecord{
		Event: m.Body, Traceparent: h.Get(mq.HeaderTraceparent), Sequence: source.Sequence, Index: source.Index,
	}}
	if protovalidate.Validate(item) != nil || !o.ValidateRecord(partition, item.Record, m.Subject, epoch, from) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	if err := o.Fence.CheckPosition(ctx, epoch, origin, frame); err != nil {
		return proof{}, err
	}
	raw := mq.PartitionStreamName(mq.StreamTelemetryRaw, partition)
	if err := o.Fence.CheckPosition(ctx, epoch, raw, source.Sequence); err != nil {
		return proof{}, err
	}
	return proof{epoch: epoch, stream: mq.StreamTelemetryRetry, record: &logRecord{
		at:   telemetry.Record{Reader: reader, Partition: partition, Frame: uint64(max(frame, 0))},
		item: item,
	}}, nil
}

func (o ReplayOptions) prepareRecord(ctx context.Context, p proof, n int32) (*preparedReplay, error) {
	if o.BuildRetry == nil {
		return nil, biz.ErrDLQMessageNotReplayable
	}
	pub, err := o.BuildRetry(ctx, p.epoch, p.record.at, int(n), []*eventv1.TelemetryRetryItem{p.record.item})
	if err != nil {
		return nil, biz.ErrDLQMessageNotReplayable.WithCause(err)
	}
	pub.Header.Set(jetstream.ExpectedStreamHeader, p.stream)
	return &preparedReplay{Msg: pub}, nil
}

// isolated 核实处理器从遥测日志隔离的信封。它重放到 UPLINK，来源头写原始日志的位置，
// 处理器据此固定规则资格为不合格。这类来源没有处理计划，只核对物理位置。
// 重放后再次隔离时，来源头仍是原始日志的位置，同样没有可核对的计划。
func (o ReplayOptions) isolated(ctx context.Context, p proof, m *dlq.Message, partition int) (proof, bool, error) {
	h := nats.Header(m.Headers)
	seq, _ := strconv.ParseInt(h.Get(mq.HeaderDLQSequence), 10, 64)
	source := ingest.RetrySource{Epoch: p.epoch.String(), Partition: o.Partitions + partition, Sequence: seq}
	_, _, log := mq.ParseTelemetryStream(p.stream)
	if !log {
		ref, known := isolatedSource(h, m)
		if !known || p.stream == mq.StreamScriptRetry || ref.Partition != source.Partition {
			return proof{}, false, nil
		}
		if ref.Epoch != source.Epoch {
			return proof{}, true, biz.ErrDLQMessageNotReplayable
		}
		source = ref
	} else if m.ReplayCount != 0 || ingest.HasSourceHeaders(h) {
		return proof{}, true, biz.ErrDLQMessageNotReplayable
	}
	if o.Fence == nil {
		return proof{}, true, biz.ErrDLQMessageNotReplayable
	}
	if err := o.Fence.CheckPosition(ctx, p.epoch, p.stream, seq); err != nil {
		return proof{}, true, err
	}
	raw := mq.PartitionStreamName(mq.StreamTelemetryRaw, partition)
	if err := o.Fence.CheckPosition(ctx, p.epoch, raw, source.Sequence); err != nil {
		return proof{}, true, err
	}
	header, err := source.ReplayHeader()
	if err != nil {
		return proof{}, true, biz.ErrDLQMessageNotReplayable
	}
	return proof{epoch: p.epoch, stream: mq.PartitionStreamName(mq.StreamUplink, partition), source: header}, true, nil
}

// isolatedSource 读取重放过的死信中的来源头。没有来源头时按普通上行继续核对。
func isolatedSource(h nats.Header, m *dlq.Message) (ingest.RetrySource, bool) {
	ref, err := ingest.ParseReplaySource(h)
	return ref, err == nil && m.ReplayCount != 0
}
