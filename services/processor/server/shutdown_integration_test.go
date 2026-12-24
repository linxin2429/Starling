//go:build integration

package server

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
)

// TestStopAndRestart 只向当前测试进程中的唯一服务发送 SIGTERM。前两个批次阻塞在产品回源，
// 后续消息已被拉入本地队列，验证正在处理的批次先完成，未处理的消息交还同一个 durable。
func TestStopAndRestart(t *testing.T) {
	f := newFlow(t)
	part := mq.Partition(f.device, 2)
	js := f.conn.JetStream()
	events, err := js.CreateOrUpdateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, part),
		jetstream.ConsumerConfig{Durable: "verify-restart", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	consumer, err := js.Consumer(t.Context(), mq.PartitionStreamName(mq.StreamUplink, part), "processor-uplink")
	require.NoError(t, err)
	const total = 34
	ids := make([]string, total)
	for i := range total {
		e := f.newMessage("property/post", fmt.Sprintf(`{"id":"x%d","params":{"power":20}}`, i))
		ids[i] = e.Mid
		if i >= 2 {
			f.send(t, e, false)
			continue
		}
		e.ProductKey = fmt.Sprintf("PendingKey%d", i)
		e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
		f.send(t, e, false)
		select {
		case <-f.started:
		case <-time.After(2 * time.Second):
			t.Fatal("没有进入产品回源")
		}
	}
	require.Eventually(t, func() bool {
		info, err := consumer.Info(t.Context())
		return err == nil && info.NumAckPending >= 3
	}, time.Second, 10*time.Millisecond)
	require.NoError(t, syscall.Kill(syscall.Getpid(), syscall.SIGTERM))
	require.Eventually(t, func() bool {
		return !f.h.app.Health().Readiness(t.Context()).Up()
	}, time.Second, 10*time.Millisecond)
	close(f.release)
	f.stop()
	info, err := events.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, info.NumPending)

	f.h = runNode(t, f.config)
	require.Eventually(t, func() bool {
		info, err := events.Info(t.Context())
		return err == nil && info.NumPending == total
	}, 45*time.Second, 50*time.Millisecond)
	subject := mq.EventSubject(part, mq.EventTypeProp, f.tenant, f.product)
	for _, id := range ids {
		require.NotNil(t, f.find(subject, id, 1))
		require.Nil(t, f.find(subject, id, 2))
	}
	f.verifyEmptyDLQ(t)
}
