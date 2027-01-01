//go:build integration

package p3check

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestVerifyConsumers(t *testing.T) {
	conn, err := nats.Connect(mqtest.StartNATS(t))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	ctx := t.Context()
	const stream = "EVENTS_0"
	// 独立列出两个原写者和规则消费者的实际配置，不能用待测清单生成服务端参数。
	eval := jetstream.ConsumerConfig{
		Durable: "rule-eval", FilterSubjects: []string{"iot.evt.*.>"}, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 30 * time.Second, MaxDeliver: -1, MaxAckPending: 4096,
	}
	latest := jetstream.ConsumerConfig{
		Durable: "data-writer-latest", FilterSubjects: []string{"iot.evt.*.prop.>"}, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 30 * time.Second, MaxDeliver: -1, MaxAckPending: 2560,
	}
	td := jetstream.ConsumerConfig{
		Durable: "data-writer-tdengine", FilterSubjects: []string{"iot.evt.*.>"}, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 60 * time.Second, MaxDeliver: -1, MaxAckPending: 6512,
	}
	m := Consumers(1, nil, nil)[stream]
	plan := map[string]map[string]Consumer{stream: {
		eval.Durable: m[eval.Durable], latest.Durable: m[latest.Durable], td.Durable: m[td.Durable],
	}}
	check := func() error { return VerifyConsumers(ctx, js, plan) }
	require.ErrorIs(t, check(), jetstream.ErrStreamNotFound)
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{"iot.evt.0.>"}})
	require.NoError(t, err)
	apply := func(t *testing.T, cfg jetstream.ConsumerConfig) {
		t.Helper()
		_, err := js.CreateOrUpdateConsumer(ctx, stream, cfg)
		require.NoError(t, err)
	}
	apply(t, eval)
	apply(t, latest)
	require.ErrorIs(t, check(), ErrConsumerDrift, "缺少原写者")
	old := td
	old.FilterSubjects = []string{"iot.evt.*.status.>", "iot.evt.*.event.>", "iot.evt.*.prop.>"}
	apply(t, old)
	require.ErrorIs(t, check(), ErrConsumerDrift, "旧版过滤不能证明连续进度")
	apply(t, td)
	require.NoError(t, check())
	require.NoError(t, check(), "核对不得修改预期")
	for _, cfg := range []jetstream.ConsumerConfig{latest, td, eval} {
		for _, tc := range []struct {
			field  string
			change func(*jetstream.ConsumerConfig)
		}{
			{"AckWait", func(c *jetstream.ConsumerConfig) { c.AckWait += time.Second }},
			{"MaxDeliver", func(c *jetstream.ConsumerConfig) { c.MaxDeliver = 8 }},
			{"MaxAckPending", func(c *jetstream.ConsumerConfig) { c.MaxAckPending-- }},
		} {
			t.Run(cfg.Durable+"/"+tc.field, func(t *testing.T) {
				drift := cfg
				tc.change(&drift)
				apply(t, drift)
				t.Cleanup(func() {
					apply(t, cfg)
					require.NoError(t, check())
				})
				err := check()
				require.ErrorIs(t, err, ErrConsumerDrift)
				require.ErrorContains(t, err, cfg.Durable)
			})
		}
	}
	unknown := eval
	unknown.Durable = "unknown"
	apply(t, unknown)
	require.ErrorIs(t, check(), ErrConsumerDrift, "多出未登记的消费者")
}
