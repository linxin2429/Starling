//go:build integration

package server

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// TestConsumerReadiness 在独立的空 JetStream 上占用最后一个分区和 DOMAIN 的消费者名额。
// 流校验与 NATS 健康检查都能成功，durable 的创建顺序则由测试控制，不依赖探针时机。
func TestConsumerReadiness(t *testing.T) {
	ctx := t.Context()
	url := startBareNATS(t)
	nc, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	const last = "EVENTS_7"
	const blocker = "reserved"
	streams := requiredStreams(8)
	for i := range streams {
		switch streams[i].Name {
		case last:
			streams[i].MaxConsumers = len(expectedDurables(last))
		case mq.StreamDomain:
			streams[i].MaxConsumers = 1
		}
	}
	require.NoError(t, mq.EnsureStreams(ctx, js, streams...))
	for _, durable := range expectedDurables(last) {
		_, err := js.CreateConsumer(ctx, last, jetstream.ConsumerConfig{Durable: blocker + durable, AckPolicy: jetstream.AckExplicitPolicy})
		require.NoError(t, err)
	}
	_, err = js.CreateConsumer(ctx, mq.StreamDomain, jetstream.ConsumerConfig{Durable: blocker, AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)

	d := testutil.NewDB(t, pg, clock.Real())
	cfg, pub := testConfig(t, d.Database, testutil.NewSigner(t, "apigw", []string{"user"}, "iot-internal"))
	_, cfg.IAM.Target, _, cfg.Product.Target = startFakes(t, pub)
	cfg.NATS.Servers = []string{url}
	h, err := New(ctx, cfg)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	env := &testEnv{handle: h, cancel: cancel, done: make(chan error, 1)}
	go func() { env.done <- h.Run(runCtx) }()
	t.Cleanup(env.stop)

	require.Eventually(t, func() bool {
		_, err := js.Consumer(ctx, "EVENTS_6", statusDurable)
		return err == nil
	}, 15*time.Second, 50*time.Millisecond)
	checkConsumerReport(t, env, http.StatusServiceUnavailable, health.StatusDown, health.StatusDown)
	code, body := env.adminGet(t, "/healthz")
	require.Equal(t, http.StatusOK, code, body)
	require.NoError(t, js.DeleteConsumer(ctx, mq.StreamDomain, blocker))
	checkConsumerReport(t, env, http.StatusServiceUnavailable, health.StatusUp, health.StatusDown)
	_, err = js.Consumer(ctx, last, statusDurable)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)

	// 只暂停已经建好的产品消费者。释放最后一个分区后，不能继续因暂停而摘流量。
	pause, err := js.PauseConsumer(ctx, mq.StreamDomain, productDeletedDurable, time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.True(t, pause.Paused)
	for _, durable := range expectedDurables(last) {
		require.NoError(t, js.DeleteConsumer(ctx, last, blocker+durable))
	}
	checkConsumerReport(t, env, http.StatusOK, health.StatusUp, health.StatusUp)
	for _, stream := range mq.EventsStreamNames(8) {
		for _, durable := range expectedDurables(stream) {
			_, err := js.Consumer(ctx, stream, durable)
			require.NoError(t, err, stream, durable)
		}
	}
	_, err = js.ResumeConsumer(ctx, mq.StreamDomain, productDeletedDurable)
	require.NoError(t, err)
}

func checkConsumerReport(t *testing.T, e *testEnv, code int, product, status string) {
	t.Helper()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		require.NotEmpty(check, e.handle.AdminAddr())
		got, body := e.adminGet(t, "/readyz")
		require.Equal(check, code, got, body)
		var report health.Report
		require.NoError(check, json.Unmarshal([]byte(body), &report))
		assert.Equal(check, health.StatusUp, report.Checks["nats"].Status)
		assert.Equal(check, health.StatusUp, report.Checks["postgres:postgres"].Status)
		assert.Equal(check, product, report.Checks[productDeletedDurable].Status)
		for _, durable := range expectedDurables("EVENTS_7") {
			assert.Equal(check, status, report.Checks[durable].Status, durable)
		}
	}, 20*time.Second, 100*time.Millisecond)
}
