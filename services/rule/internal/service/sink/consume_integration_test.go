//go:build integration

package sink

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type receiver chan biz.Pointer

func (r receiver) Accept(ctx context.Context, p biz.Pointer) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case r <- p:
		return nil
	}
}

// 在真实 JetStream 工作队列上核实验收过滤、原始信封和 ack，队列不连接任何外部目标。
func TestGroupConsumer(t *testing.T) {
	c, msg := samplePointer(t)
	ch := make(receiver, 1)
	c.Receiver = ch
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	cfg.Name = "rule"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(t.Context())) }()
	options := mq.StreamOptions{MaxBytes: 256 << 20}
	queue := mq.SinkStream(c.Group, []uuid.UUID{received(msg).Tenant()}, 2048, options)
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(), queue, mq.DLQStream(options)))
	consumer, err := mq.NewConsumer(conn, c.Spec())
	require.NoError(t, err)
	var group errgroup.Group
	group.Go(func() error { return consumer.Run(ctx) })
	defer func() { cancel(); require.NoError(t, group.Wait()) }()
	select {
	case <-consumer.Ready():
	case <-ctx.Done():
		t.Fatal("启动超时")
	}
	publisher := mq.NewPublisher(conn, mq.PublisherOptions{Service: "rule"})
	ack, err := publisher.PublishMsg(ctx, msg)
	require.NoError(t, err)
	select {
	case p := <-ch:
		require.Equal(t, received(msg).ID(), p.Action)
		require.Equal(t, ack.Sequence, uint64(p.Sequence))
	case <-ctx.Done():
		t.Fatal("消息未接管")
	}
	stream, err := conn.JetStream().Stream(ctx, queue.Name)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := stream.Info(ctx)
		return err == nil && info.State.Msgs == 0
	}, 5*time.Second, 20*time.Millisecond)
}
