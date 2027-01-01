package mq

import (
	"context"
	"fmt"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

// 绑定过程只读已有持久消费者。每次重新绑定都要复核，防止静默重建并越过待处理位置。
func (s *ConsumerSpec) bind(ctx context.Context, stream jetstream.Stream) (jetstream.Consumer, error) {
	sub, err := stream.Consumer(ctx, s.Durable)
	if err != nil {
		return nil, fmt.Errorf("mq: 读取预置 durable %s: %w", s.Durable, err)
	}
	c := &sub.CachedInfo().Config
	filters := c.FilterSubjects
	if c.FilterSubject != "" {
		filters = slices.Concat(filters, []string{c.FilterSubject})
	}
	if c.Durable != s.Durable || c.HeadersOnly || c.DeliverSubject != "" ||
		c.AckPolicy != jetstream.AckExplicitPolicy ||
		c.DeliverPolicy != s.DeliverPolicy || c.AckWait != s.AckWait || c.MaxDeliver != ServerMaxDeliver ||
		c.MaxAckPending != s.MaxAckPending || !slices.Equal(c.BackOff, s.BackOff) ||
		!sameSubjects(filters, s.FilterSubjects) {
		return nil, fmt.Errorf("mq: 预置 durable %s 参数或过滤范围不一致", s.Durable)
	}
	return sub, nil
}
