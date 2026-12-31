package telemetry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

// 预取上限。帧最大约 1 MB，按字节限制可以避免大帧占满内存。
const (
	followBytes  = 8 << 20
	followBuffer = 64
)

// Message 是日志中的一帧。Pending 是服务端在它之后还没有发出的帧数。
type Message struct {
	mq.Message
	Sequence uint64
	Pending  uint64
}

// GapError 表示要读的帧已不在日志中。读者须先确认自己仍持有分区，再判断是否真的丢失。
type GapError struct {
	Want, Got uint64
}

func (e *GapError) Error() string {
	return fmt.Sprintf("telemetry: 期望序号 %d，读到 %d", e.Want, e.Got)
}

// Follower 按次序读取一条日志。它使用临时的有序消费者，服务端不保存确认，位置由读者自己保存。
type Follower struct {
	msgs   chan jetstream.Msg
	failed chan error
	stop   func()
	next   uint64
	held   jetstream.Msg
}

// Follow 从 after 之后开始读取。读到的首帧不紧接 after 时，Next 返回 GapError。
func (l *Log) Follow(ctx context.Context, kind string, p int, after uint64) (*Follower, error) {
	name := mq.PartitionStreamName(kind, p)
	consumer, err := l.js.OrderedConsumer(ctx, name, jetstream.OrderedConsumerConfig{
		DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: after + 1,
		InactiveThreshold: 30 * time.Second, MaxResetAttempts: 5,
	})
	if err != nil {
		return nil, fmt.Errorf("telemetry: 读取 %s: %w", name, err)
	}
	done := make(chan struct{})
	f := &Follower{
		msgs: make(chan jetstream.Msg, followBuffer), failed: make(chan error, 1), next: after + 1,
	}
	cc, err := consumer.Consume(func(m jetstream.Msg) {
		// 通道写满时在此等待，拉取随之停止，读者变慢不会使内存增长。
		select {
		case f.msgs <- m:
		case <-done:
		}
	}, jetstream.PullMaxBytes(followBytes), jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		if !fatal(err) {
			return
		}
		select {
		case f.failed <- fmt.Errorf("telemetry: 读取 %s 中断: %w", name, err):
		default:
		}
	}))
	if err != nil {
		return nil, fmt.Errorf("telemetry: 读取 %s: %w", name, err)
	}
	f.stop = func() {
		close(done)
		cc.Stop()
		<-cc.Closed()
	}
	return f, nil
}

// fatal 区分需要重建的错误。心跳缺失等由有序消费者自行恢复。
func fatal(err error) bool {
	return errors.Is(err, jetstream.ErrOrderedConsumerReset) || errors.Is(err, jetstream.ErrConsumerDeleted) ||
		errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, nats.ErrConnectionClosed)
}

// Close 停止读取并等待回调退出。
func (f *Follower) Close() { f.stop() }

// Next 等待至少一帧，然后取走已经到达的后续帧，至多 count 帧或 size 字节。wait 内没有新帧时返回空。
func (f *Follower) Next(ctx context.Context, wait <-chan time.Time, count, size int) ([]Message, error) {
	first := f.held
	f.held = nil
	if first == nil {
		select {
		case first = <-f.msgs:
		default:
			select {
			case first = <-f.msgs:
			case err := <-f.failed:
				return nil, err
			case <-wait:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	out := make([]Message, 0, min(count, len(f.msgs)+1))
	total := 0
	for m := first; ; {
		item, err := f.accept(m)
		if err != nil {
			if len(out) > 0 {
				// 先交出连续的部分，下一次调用再报告缺口。
				f.held = m
				return out, nil
			}
			return nil, err
		}
		out = append(out, item)
		total += len(m.Data())
		if len(out) >= count {
			return out, nil
		}
		select {
		case m = <-f.msgs:
			if total+len(m.Data()) > size {
				f.held = m
				return out, nil
			}
		default:
			return out, nil
		}
	}
}

func (f *Follower) accept(m jetstream.Msg) (Message, error) {
	meta, err := m.Metadata()
	if err != nil {
		return Message{}, fmt.Errorf("telemetry: 解析位置: %w", err)
	}
	if meta.Sequence.Stream != f.next {
		return Message{}, &GapError{Want: f.next, Got: meta.Sequence.Stream}
	}
	f.next++
	return Message{
		Message:  mq.Message{Subject: m.Subject(), Header: m.Headers(), Data: m.Data()},
		Sequence: meta.Sequence.Stream, Pending: meta.NumPending,
	}, nil
}
