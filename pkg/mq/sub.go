package mq

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

var (
	// ErrSubMissing 表示同一代的主节点两次确认原序号不再存在。只有此错误可据此登记物理缺口。
	ErrSubMissing = errors.New("mq: SUB 原序号已被淘汰")
	// ErrSubGeneration 表示 SUB 被重建或恢复后水位倒退，旧映射必须隔离。
	ErrSubGeneration = errors.New("mq: SUB 代次或水位不匹配")
	// ErrSubIdentity 表示索引引用非法或原序号的消息归属不符。
	ErrSubIdentity = errors.New("mq: SUB 位置与消息归属不匹配")
	// ErrSubUnavailable 表示 SUB 不具备权威读取条件，不能据此推断消息被淘汰。
	ErrSubUnavailable = errors.New("mq: SUB 当前不能权威读取")
)

// SubReference 仅由可信的订阅索引填充，不接受客户提交的流名、序号或主题。
type SubReference struct {
	Tenant, Subscription, Action uuid.UUID
	Created                      time.Time
	Sequence                     uint64
}

// SubRecord 是精确序号对应的原始消息，供上层按原字节核对摘要。PublishedAt 是 broker 入流时刻。
type SubRecord struct {
	Message
	PublishedAt time.Time
}

// SubCreated 取可权威读取的 SUB 创建时刻，持久化时须保留纳秒精度，与部署维护的代次共同核对。
func (c *Conn) SubCreated(ctx context.Context) (time.Time, error) {
	s, err := c.js.Stream(ctx, StreamSub)
	if err != nil {
		return time.Time{}, fmt.Errorf("mq: 核对 SUB: %w", err)
	}
	info := s.CachedInfo()
	if _, err := subLeader(info); err != nil {
		return time.Time{}, err
	}
	return info.Created, nil
}

// SubGet 只按持久索引的原序号在 SUB 主节点定位，不查下一条，不接受其他租户或订阅的消息。
// 前后都核对流代次和水位；发现缺失时，在同一主节点再查一次，避免将切主误作物理淘汰。
func (c *Conn) SubGet(ctx context.Context, ref SubReference) (*SubRecord, error) {
	if ref.Sequence == 0 || ref.Created.IsZero() || ref.Tenant == uuid.Nil ||
		ref.Subscription == uuid.Nil || ref.Action == uuid.Nil {
		return nil, ErrSubIdentity
	}
	s, err := c.js.Stream(ctx, StreamSub)
	if err != nil {
		return nil, fmt.Errorf("mq: 获取 SUB: %w", err)
	}
	return ref.read(ctx, s)
}

func (r SubReference) read(ctx context.Context, s jetstream.Stream) (*SubRecord, error) {
	first := s.CachedInfo()
	leader, err := r.match(first)
	if err != nil {
		return nil, err
	}
	lastSeq := first.State.LastSeq
	for range 2 {
		raw, readErr := s.GetMsg(ctx, r.Sequence)
		if readErr != nil && !errors.Is(readErr, jetstream.ErrMsgNotFound) {
			return nil, fmt.Errorf("mq: 读取 SUB 原序号: %w", readErr)
		}
		info, err := s.Info(ctx)
		if err != nil {
			return nil, fmt.Errorf("mq: 复核 SUB: %w", err)
		}
		if current, err := r.match(info); err != nil {
			return nil, err
		} else if current != leader {
			return nil, ErrSubUnavailable
		}
		// 同一代还原到较早的快照时，流尾可能仍覆盖目标序号。每次复核必须
		// 同时满足前一次观测，不能把还原期间的查无结果认作普通物理淘汰。
		if info.State.LastSeq < lastSeq {
			return nil, ErrSubGeneration
		}
		lastSeq = info.State.LastSeq
		if readErr == nil {
			return r.record(raw)
		}
	}
	return nil, ErrSubMissing
}

func (r SubReference) record(raw *jetstream.RawStreamMsg) (*SubRecord, error) {
	msg := Message{Subject: raw.Subject, Header: raw.Header, Data: raw.Data}
	if raw.Sequence != r.Sequence || raw.Time.IsZero() || raw.Subject != SubSubject(r.Tenant, r.Subscription) ||
		msg.Tenant() != r.Tenant || len(msg.Header[HeaderID]) != 1 || msg.ID() != r.Action.String() {
		return nil, ErrSubIdentity
	}
	return &SubRecord{Message: msg, PublishedAt: raw.Time}, nil
}

func (r SubReference) match(info *jetstream.StreamInfo) (string, error) {
	leader, err := subLeader(info)
	if err != nil {
		return "", err
	}
	if !r.Created.Equal(info.Created) || info.State.LastSeq < r.Sequence {
		return "", ErrSubGeneration
	}
	return leader, nil
}

func subLeader(info *jetstream.StreamInfo) (string, error) {
	// nats.go 会根据 AllowDirect 自动选择读取协议，允许副本读取时不发出 GetMsg。
	if info == nil || info.Config.AllowDirect || info.Config.Name != StreamSub ||
		info.Created.IsZero() || info.State.Lost != nil {
		return "", ErrSubUnavailable
	}
	if info.Cluster == nil && info.Config.Replicas == 1 {
		return "", nil
	}
	if info.Cluster == nil || info.Cluster.Leader == "" {
		return "", ErrSubUnavailable
	}
	return info.Cluster.Leader, nil
}
