package telemetry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

var (
	// ErrConflict 表示末尾序号已变化，另一个写者先写成功。本次结果必须丢弃，重新读取末帧。
	ErrConflict = errors.New("telemetry: 末尾序号已变化")
	// ErrUncertain 表示没有收到确认，写入可能已经生效。不能只更新序号再写，必须重新读取末帧的来源终点。
	ErrUncertain = errors.New("telemetry: 写入结果不明")
	// ErrFull 表示日志已写满。
	ErrFull = errors.New("telemetry: 日志已写满")
	// ErrLost 表示日志中的位置与已保存的位置矛盾，或末帧缺失。须人工核对并更换来源代，不能续写。
	ErrLost = errors.New("telemetry: 日志身份或末帧丢失")
)

// Log 访问一个来源代的原始日志与标准化日志。
type Log struct {
	js         jetstream.JetStream
	clock      clock.Clock
	builder    *mq.Builder
	epoch      uuid.UUID
	partitions int
	writer     string

	mu      sync.Mutex
	streams map[string]jetstream.Stream // 由 mu 保护
}

// NewLog 打开日志。writer 写入帧中用于排查，只读场景可以为空。
func NewLog(c *mq.Conn, service, writer string, epoch uuid.UUID, partitions int) (*Log, error) {
	if err := mq.CheckTelemetryPartitions(partitions); err != nil {
		return nil, err
	}
	if epoch.Version() != 7 {
		return nil, ErrEpoch
	}
	return &Log{
		js: c.JetStream(), clock: c.Clock(), builder: mq.NewBuilder(service, c.Clock(), nil), epoch: epoch,
		partitions: partitions, writer: writer, streams: make(map[string]jetstream.Stream),
	}, nil
}

// Partitions 返回日志分区数。
func (l *Log) Partitions() int { return l.partitions }

// Epoch 返回来源代。
func (l *Log) Epoch() uuid.UUID { return l.epoch }

func (l *Log) stream(ctx context.Context, name string) (jetstream.Stream, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s := l.streams[name]; s != nil {
		return s, nil
	}
	s, err := l.js.Stream(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("telemetry: 打开 %s: %w", name, err)
	}
	// 末帧和位置必须由 leader 应答，否则落后的副本会让写者从旧位置重写。
	if s.CachedInfo().Config.AllowDirect {
		return nil, fmt.Errorf("%w: %s 允许非 leader 读取", mq.ErrStreamMismatch, name)
	}
	l.streams[name] = s
	return s, nil
}

// Tail 是标准化日志的末尾。Frame 为 nil 表示从未写入过。
type Tail struct {
	Sequence uint64
	Frame    *eventv1.TelemetryFrame
}

// Through 返回末帧的来源终点，处理器从它之后继续。
func (t Tail) Through() Source {
	if t.Frame == nil {
		return Source{}
	}
	return SourceOf(t.Frame.GetThrough())
}

// Tail 读取标准化日志的末帧。流曾经写入却没有末帧时返回 ErrLost：无法与新建的空流区分，续写会重复处理全部来源。
func (l *Log) Tail(ctx context.Context, p int) (Tail, error) {
	name := mq.PartitionStreamName(mq.StreamTelemetry, p)
	s, err := l.stream(ctx, name)
	if err != nil {
		return Tail{}, err
	}
	raw, err := s.GetLastMsgForSubject(ctx, mq.TelemetrySubject(p))
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		info, infoErr := s.Info(ctx)
		if infoErr != nil {
			return Tail{}, fmt.Errorf("telemetry: 核对 %s: %w", name, infoErr)
		}
		if info.State.LastSeq != 0 {
			return Tail{}, fmt.Errorf("%w: %s 末尾为 %d 但没有末帧", ErrLost, name, info.State.LastSeq)
		}
		return Tail{}, nil
	}
	if err != nil {
		return Tail{}, fmt.Errorf("telemetry: 读取 %s 末帧: %w", name, err)
	}
	f, err := DecodeFrame(&mq.Message{Subject: raw.Subject, Header: raw.Header, Data: raw.Data})
	if err != nil {
		return Tail{}, fmt.Errorf("telemetry: %s 末帧: %w", name, err)
	}
	if f.GetSourceEpoch() != l.epoch.String() || int(f.GetPartition()) != p {
		return Tail{}, ErrEpoch
	}
	return Tail{Sequence: raw.Sequence, Frame: f}, nil
}

// Append 以末尾序号为条件写入一帧，返回新的末尾。它不带 Nats-Msg-Id，也不自动重试：
// 去重会在条件未检验时返回成功，自动重试会把自己的首次写入当成冲突。
func (l *Log) Append(ctx context.Context, p int, tail Tail, f *eventv1.TelemetryFrame) (Tail, error) {
	f.SourceEpoch, f.Partition, f.Writer = l.epoch.String(), int32(p), l.writer //nolint:gosec // 分区不超过 512
	f.Start = tail.Through().proto()
	through := SourceOf(f.GetThrough())
	if !Contiguous(tail.Through(), f) {
		return Tail{}, fmt.Errorf("telemetry: 来源区间 %s 不接续末帧 %s", through, tail.Through())
	}
	if len(f.GetOutcomes()) > MaxOutcomes {
		return Tail{}, ErrTooLarge
	}
	if err := protovalidate.Validate(f); err != nil {
		// 校验错误可能带有报文取值，只保留类别。
		return Tail{}, ErrInvalid
	}
	msg, err := build(ctx, l.builder, &mq.Event{
		Subject: mq.TelemetrySubject(p), Type: mq.CETypeTelemetryFramed,
		Header: map[string][]string{HeaderThrough: {through.String()}},
	}, f)
	if err != nil {
		return Tail{}, err
	}
	delete(msg.Header, mq.HeaderMsgID)
	name := mq.PartitionStreamName(mq.StreamTelemetry, p)
	ack, err := l.js.PublishMsg(ctx, msg, jetstream.WithExpectLastSequence(tail.Sequence),
		jetstream.WithExpectStream(name), jetstream.WithRetryAttempts(0))
	switch {
	case err == nil && ack.Stream == name && !ack.Duplicate && ack.Sequence == tail.Sequence+1:
		return Tail{Sequence: ack.Sequence, Frame: f}, nil
	case err == nil:
		return Tail{}, fmt.Errorf("%w: 确认与请求不符", ErrLost)
	case conflict(err):
		return Tail{}, ErrConflict
	case mq.IsStreamFull(err):
		return Tail{}, ErrFull
	default:
		return Tail{}, errors.Join(ErrUncertain, err)
	}
}

// Bounds 是一条日志的保留范围、创建时间和用量。
type Bounds struct {
	First, Last     uint64
	Created         time.Time
	Bytes, MaxBytes uint64
}

// Bounds 读取一条日志的范围。kind 为 mq.StreamTelemetryRaw 或 mq.StreamTelemetry。
func (l *Log) Bounds(ctx context.Context, kind string, p int) (Bounds, error) {
	s, err := l.stream(ctx, mq.PartitionStreamName(kind, p))
	if err != nil {
		return Bounds{}, err
	}
	info, err := s.Info(ctx)
	if err != nil {
		return Bounds{}, fmt.Errorf("telemetry: 读取 %s_%d 范围: %w", kind, p, err)
	}
	if info.State.Lost != nil || info.State.LastSeq > math.MaxInt64 {
		return Bounds{}, fmt.Errorf("%w: %s_%d", ErrLost, kind, p)
	}
	return Bounds{
		First: info.State.FirstSeq, Last: info.State.LastSeq, Created: info.Created.UTC(),
		Bytes: info.State.Bytes, MaxBytes: uint64(max(info.Config.MaxBytes, 0)),
	}, nil
}

// purge 清理序号不大于 through 的帧。拒绝无条件清理，也不允许清到末帧。
func (l *Log) purge(ctx context.Context, kind string, p int, through, last uint64) error {
	if through == 0 || kind == mq.StreamTelemetry && through >= last || through > last {
		return fmt.Errorf("telemetry: 拒绝把 %s_%d 清理到 %d，末尾为 %d", kind, p, through, last)
	}
	s, err := l.stream(ctx, mq.PartitionStreamName(kind, p))
	if err != nil {
		return err
	}
	if err := s.Purge(ctx, jetstream.WithPurgeSequence(through+1)); err != nil {
		return fmt.Errorf("telemetry: 清理 %s_%d: %w", kind, p, err)
	}
	return nil
}
