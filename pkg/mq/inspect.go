package mq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// StreamUsage 是一次流用量查询的结果。未限制容量时 MaxBytes 为零。
type StreamUsage struct {
	Bytes, MaxBytes uint64
	HasLeader       bool
}

// StreamUsage 查询流的当前用量，需要 $JS.API.STREAM.INFO.<stream> 的发布权。
func (c *Conn) StreamUsage(ctx context.Context, stream string) (StreamUsage, error) {
	s, err := c.js.Stream(ctx, stream)
	if err != nil {
		return StreamUsage{}, fmt.Errorf("mq: 查询流 %s 的用量: %w", stream, err)
	}
	info := s.CachedInfo()
	// 非集群的单副本流不返回 Cluster，本次读取成功即可确认服务端在处理请求。
	leader := info.Config.Replicas == 1
	if info.Cluster != nil {
		leader = info.Cluster.Leader != ""
	}
	return StreamUsage{
		Bytes: info.State.Bytes, MaxBytes: uint64(max(info.Config.MaxBytes, 0)), HasLeader: leader,
	}, nil
}

// ConsumerAckFloor 返回 durable 连续确认到的流序号，需要 $JS.API.CONSUMER.INFO.<stream>.<durable> 的发布权。
func (c *Conn) ConsumerAckFloor(ctx context.Context, stream, durable string) (uint64, error) {
	consumer, err := c.js.Consumer(ctx, stream, durable)
	if err != nil {
		return 0, fmt.Errorf("mq: 查询 %s 上 %s 的确认位置: %w", stream, durable, err)
	}
	return consumer.CachedInfo().AckFloor.Stream, nil
}

// DLQStats 是同一次查询取得的流尾序号和各匹配 subject 的死信数。
type DLQStats struct {
	LastSeq  uint64
	Subjects map[string]uint64
}

// DLQMessage 是一条死信，保留写入 DLQ 时的 subject、头与消息体。Time 为写入 DLQ 的时间。
type DLQMessage struct {
	Message
	Sequence uint64
	Time     time.Time
}

// ErrDLQMessageNotFound 表示指定序号或过滤条件下的死信不存在。
var ErrDLQMessageNotFound = errors.New("mq: 死信不存在")

func validateDLQFilter(filter string) error {
	if !strings.HasPrefix(filter, "dlq.") {
		return fmt.Errorf("%w: 死信过滤条件必须以 dlq. 开头", ErrInvalidSubject)
	}
	return ValidateFilter(filter)
}

// DLQStats 按 filter 统计死信，filter 须以 dlq. 开头，可含通配符。
func (c *Conn) DLQStats(ctx context.Context, filter string) (DLQStats, error) {
	if err := validateDLQFilter(filter); err != nil {
		return DLQStats{}, err
	}
	s, err := c.js.Stream(ctx, StreamDLQ)
	if err != nil {
		return DLQStats{}, fmt.Errorf("mq: 获取 DLQ: %w", err)
	}
	info, err := s.Info(ctx, jetstream.WithSubjectFilter(filter))
	if err != nil {
		return DLQStats{}, fmt.Errorf("mq: 统计死信: %w", err)
	}
	return DLQStats{LastSeq: info.State.LastSeq, Subjects: info.State.Subjects}, nil
}

// DLQGet 按流序号读取一条死信，序号从 1 开始。
func (c *Conn) DLQGet(ctx context.Context, seq uint64) (*DLQMessage, error) {
	if seq == 0 {
		return nil, ErrDLQMessageNotFound
	}
	return c.readDLQ(ctx, seq)
}

// DLQNext 返回序号不小于 fromSeq 且匹配 filter 的第一条死信。filter 须以 dlq. 开头，可含通配符。
func (c *Conn) DLQNext(ctx context.Context, fromSeq uint64, filter string) (*DLQMessage, error) {
	if err := validateDLQFilter(filter); err != nil {
		return nil, err
	}
	return c.readDLQ(ctx, max(fromSeq, 1), jetstream.WithGetMsgSubject(filter))
}

func (c *Conn) readDLQ(ctx context.Context, seq uint64, opts ...jetstream.GetMsgOpt) (*DLQMessage, error) {
	s, err := c.js.Stream(ctx, StreamDLQ)
	if err != nil {
		return nil, fmt.Errorf("mq: 获取 DLQ: %w", err)
	}
	m, err := s.GetMsg(ctx, seq, opts...)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return nil, ErrDLQMessageNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("mq: 从序号 %d 读取死信: %w", seq, err)
	}
	return &DLQMessage{Subject: m.Subject, Header: m.Header, Data: m.Data, Sequence: m.Sequence, Time: m.Time}, nil
}

// DLQDelete 按流序号删除死信。已被其他处理者删除或过期时返回 ErrDLQMessageNotFound。
func (c *Conn) DLQDelete(ctx context.Context, seq uint64) error {
	if seq == 0 {
		return ErrDLQMessageNotFound
	}
	s, err := c.js.Stream(ctx, StreamDLQ)
	if err != nil {
		return fmt.Errorf("mq: 获取 DLQ: %w", err)
	}
	err = s.DeleteMsg(ctx, seq)
	if err == nil {
		return nil
	}
	// nats.go 的 DeleteMsg 将服务端具体错误转成字符串，失败后复核同一序号，避免把其他故障当作不存在。
	if errors.Is(err, jetstream.ErrMsgDeleteUnsuccessful) {
		if _, check := s.GetMsg(ctx, seq); errors.Is(check, jetstream.ErrMsgNotFound) {
			return ErrDLQMessageNotFound
		} else if check != nil {
			err = errors.Join(err, check)
		}
	}
	return fmt.Errorf("mq: 删除死信 %d: %w", seq, err)
}
