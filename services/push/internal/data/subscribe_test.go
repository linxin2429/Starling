package data

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

func TestRealtimeSubscriptionPermission(t *testing.T) {
	blocked := idgen.New()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true, NoLog: true,
		NoAuthUser: "push", Users: []*server.User{{Username: "push", Permissions: &server.Permissions{
			Subscribe: &server.SubjectPermission{Deny: []string{mq.RealtimeFilter(blocked)}},
		}}},
	})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	require.True(t, srv.ReadyForConnections(5*time.Second))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{srv.ClientURL()}
	cfg.Name = "push"
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	rt := Realtime{Conn: conn, Clock: clock.Real()}
	receive := func(*biz.Update) { t.Error("被拒绝的订阅不能派发消息") }
	for range 2 {
		stream, err := rt.Subscribe(ctx, uuid.UUID(blocked), receive)
		require.ErrorIs(t, err, nats.ErrPermissionViolation)
		require.Nil(t, stream)
		// 权限拒绝不影响物理连接，单独等待 PONG 得不到上一次 SUB 的拒绝信息。
		require.NoError(t, conn.Flush(ctx))
	}
	// 共享连接中之前的拒绝不能阻止其他租户订阅。
	stream, err := rt.Subscribe(ctx, uuid.UUID(idgen.New()), receive)
	require.NoError(t, err)
	require.NoError(t, stream.Close())
}
