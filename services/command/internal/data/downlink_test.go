package data

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 服务端拒绝 SUB 时仍会响应后面的 PING。下发前必须发现 ACL 错误，且不能留下本地订阅。
func TestSubscribePermission(t *testing.T) {
	denied := idgen.New()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true, NoLog: true,
		NoAuthUser: "command",
		Users: []*server.User{{Username: "command", Permissions: &server.Permissions{
			Subscribe: &server.SubjectPermission{Deny: []string{mq.RPCReplySubject(denied)}},
		}}},
	})
	require.NoError(t, err)
	var group sync.WaitGroup
	group.Go(srv.Start)
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown(); group.Wait() })
	require.True(t, srv.ReadyForConnections(5*time.Second))
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{srv.ClientURL()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(ctx))) })
	d := NewDownlink(conn, clock.Real(), slog.New(slog.DiscardHandler))
	base := conn.NATS().NumSubscriptions()
	for range 2 {
		ch, stop, err := d.Subscribe(ctx, denied)
		require.ErrorIs(t, err, nats.ErrPermissionViolation)
		require.Nil(t, ch)
		require.Nil(t, stop)
		require.Equal(t, base, conn.NATS().NumSubscriptions())
	}
	// 共用连接以前发生过拒绝，仍然可以建立其他合法的应答订阅。
	id := idgen.New()
	ch, stop, err := d.Subscribe(ctx, id)
	require.NoError(t, err)
	require.NoError(t, conn.NATS().Publish(mq.RPCReplySubject(id), nil))
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal("合法应答未唤醒等待者")
	}
	stop()
	require.Equal(t, base, conn.NATS().NumSubscriptions())
}
