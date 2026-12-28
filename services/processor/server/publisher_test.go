package server

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
	"github.com/linxin2429/Starling/services/processor/internal/data"
)

// TestDrainBeforeConnectionClose 在两个退出钩子之间检查异步在途数，确保回执订阅仍有机会收尾。
func TestDrainBeforeConnectionClose(t *testing.T) {
	t.Parallel()
	cfg, _ := nodeConfig(t, mqtest.RunServer(t), "127.0.0.1:1")
	cfg.NATS.AsyncPublishTimeout = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a, err := app.New(ctx, cfg.App)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.WithoutCancel(ctx))) })
	conn, err := mq.Connect(ctx, cfg.NATS)
	require.NoError(t, err)
	a.OnStop("nats", conn.Close)
	pending := -1
	var connected bool
	a.OnStop("check", func(context.Context) error {
		pending = conn.JetStream().PublishAsyncPending()
		connected = conn.NATS().IsConnected()
		return nil
	})
	_, err = conn.NATS().Subscribe("iot.trace.>", func(*nats.Msg) {})
	require.NoError(t, err)
	require.NoError(t, conn.Flush(ctx))
	m, err := data.NewMetrics(a.Metrics(), nil)
	require.NoError(t, err)
	w := wiring{
		app: a, cfg: cfg, metrics: m, conn: conn, pub: mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"}),
		uplinks: []*biz.Gate{{}}, timer: new(biz.Gate),
	}
	pub := w.publisher(nil)
	pub.Trace(ctx, []biz.MessageTrace{{
		Identity: biz.Identity{TenantID: idgen.New(), DeviceID: idgen.New(), ProductID: idgen.New()},
		MID:      idgen.New(), ReceiveTime: a.Clock().Now(), Topic: "test", Code: 200,
	}})
	require.Equal(t, 1, conn.JetStream().PublishAsyncPending())
	require.NoError(t, a.Close(ctx))
	require.True(t, connected)
	require.Zero(t, pending)
	require.True(t, conn.NATS().IsClosed())
}
