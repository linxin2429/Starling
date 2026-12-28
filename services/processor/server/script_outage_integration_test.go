//go:build integration && chaos

package server

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/conf"
)

// TestLongScriptOutage 使用真实的十分钟故障窗口，超过 EVENTS 的两分钟消息去重窗口，
// 但在 Valkey 的十五分钟记录期内。gRPC 健康检查始终成功，业务调用持续失败。
func TestLongScriptOutage(t *testing.T) {
	f := startFlow(t, func(f *flow) bool {
		f.config.Breaker.Pool = conf.DefaultConfig().Breaker.Pool
		return true
	})
	part := mq.Partition(f.device, 2)
	js := f.conn.JetStream()
	events, err := js.CreateOrUpdateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, part),
		jetstream.ConsumerConfig{Durable: "verify-after-retry", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	retry, err := js.Consumer(t.Context(), mq.StreamScriptRetry, "processor-script-p0")
	require.NoError(t, err)
	f.encodeDown.Store(true)
	e := f.debugMessage("model/up_raw", "long-outage")
	f.send(t, e, false)
	f.wait(t, mq.ScriptRetrySubject("p0", false), e.Mid, 1)
	require.EqualValues(t, 200, f.trace(t, e.Mid).Code)
	f.event(t, mq.EventTypeProp, e.Mid)
	f.down.Store(true)
	start := time.Now()
	require.Eventually(t, func() bool {
		return time.Since(start) >= 10*time.Minute
	}, 10*time.Minute+5*time.Second, time.Second)
	require.Nil(t, f.find(mq.DownSubject("connector-1"), "", 1))
	f.verifyEmptyDLQ(t)
	calls := f.decodeCalls.Load()
	require.Greater(t, calls, int32(5))
	f.encodeDown.Store(false)
	f.down.Store(false)
	require.Eventually(t, func() bool {
		return f.find(mq.DownSubject("connector-1"), "", 1) != nil
	}, 2*time.Minute, 100*time.Millisecond)
	require.Equal(t, "binary-ack", string(f.downlink(t, 1).Payload))
	attempts := deliveriesAfter(t, retry, 0)
	require.LessOrEqual(t, attempts, uint64(6))
	seen, err := events.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, seen.NumPending)
	subj := mq.EventSubject(part, mq.EventTypeProp, f.tenant, f.product)
	require.Nil(t, f.find(subj, e.Mid, 2))
	require.Nil(t, f.find(mq.TraceSubject(part), e.Mid, 2))
	f.verifyEmptyDLQ(t)
	t.Logf("脚本故障与恢复共 %s，解码调用 %d 次，SCRIPT_RETRY 投递 %d 次", time.Since(start), calls, attempts)
}
