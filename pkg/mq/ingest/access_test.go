package ingest

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
)

func TestIngestLimitedRoles(t *testing.T) {
	const (
		plan    = "ingest.plan.019f0000000070008000000000000001.0.block."
		control = "ingest.control.019f0000000070008000000000000001.0."
	)
	role := func(name string, subjects ...string) *server.User {
		common := []string{"$JS.API.INFO", "$JS.API.STREAM.INFO.PROC_GUARD", "$JS.API.STREAM.INFO.PROC_PLAN_0"}
		return &server.User{Username: name, Permissions: &server.Permissions{
			Publish:   &server.SubjectPermission{Allow: slices.Concat(common, subjects)},
			Subscribe: &server.SubjectPermission{Allow: []string{"_INBOX.>"}},
		}}
	}
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
		NoAuthUser: "installer", Users: []*server.User{
			{Username: "installer"},
			role("processor", "$JS.API.STREAM.MSG.GET.PROC_GUARD", "$JS.API.STREAM.MSG.GET.PROC_PLAN_0",
				plan+"*.*.*.head", plan+"*.*.*.part.*.*", control+"verify.0"),
			role("maintainer", "$JS.API.STREAM.PURGE.PROC_PLAN_0", control+"guard"),
		},
	})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	require.True(t, srv.ReadyForConnections(10*time.Second))
	url := srv.ClientURL()
	admin := storeAt(t, url, 1, 32<<20)
	start := initial(t, admin, 0)
	reader := roleAt(t, url, "processor")
	maintenance := roleAt(t, url, "maintainer")
	ctx := t.Context()
	g, err := reader.ReadGuard(ctx, epochID, 0)
	require.NoError(t, err)
	require.Equal(t, start, g)
	p, err := reader.Select(ctx, g, 1, "ingress", make([]byte, partSize+1))
	require.NoError(t, err)
	again, ok, err := reader.Lookup(ctx, g, 1, "ingress")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, p, again)
	require.NoError(t, reader.Verify(ctx, g, 0, []Plan{p}))
	// 分配给另一副本的校验槽、维护专属写权、维护身份读取正文和普通身份清理均应被拒。
	denied(t, url, "processor", func(ctx context.Context, s *Store) error { return s.Verify(ctx, g, 1, []Plan{p}) })
	denied(t, url, "processor", func(ctx context.Context, s *Store) error { _, err := s.AdvanceGuard(ctx, g, 1); return err })
	denied(t, url, "maintainer", func(ctx context.Context, s *Store) error { _, _, err := s.Lookup(ctx, g, 1, "ingress"); return err })
	denied(t, url, "maintainer", func(ctx context.Context, s *Store) error { _, err := s.ReadGuard(ctx, epochID, 0); return err })
	next, err := maintenance.AdvanceGuard(ctx, g, 1)
	require.NoError(t, err)
	denied(t, url, "processor", func(ctx context.Context, s *Store) error { _, err := s.Purge(ctx, next, 1, 1); return err })
	n, err := maintenance.Count(ctx, next, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
	n, err = maintenance.Purge(ctx, next, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
}

func roleAt(t *testing.T, url, role string, opts ...nats.Option) *Store {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	opts = append(opts, nats.UserInfo(role, ""))
	conn, err := mq.Connect(t.Context(), cfg, mq.WithNATSOptions(opts...))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close(context.Background())) })
	return NewStore(conn)
}

func denied(t *testing.T, url, role string, run func(context.Context, *Store) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	violations := make(chan error, 1)
	s := roleAt(t, url, role, nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		select {
		case violations <- err:
		default:
		}
		cancel()
	}))
	require.Error(t, run(ctx, s))
	select {
	case err := <-violations:
		require.ErrorIs(t, err, nats.ErrPermissionViolation)
	case <-time.After(5 * time.Second):
		t.Fatal("未收到 NATS ACL 拒绝证据")
	}
}

func TestVerifySlotReuseWithNoPlanCapacity(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	selected, err := s.Select(ctx, g, 1, "ingress", []byte("retained"))
	require.NoError(t, err)
	// 只在本测试独占流模拟容量耗尽，不调用生产部署接口下调配置。
	st, err := s.planStream(ctx, g)
	require.NoError(t, err)
	info, err := st.Info(ctx)
	require.NoError(t, err)
	cfg := info.Config
	if info.State.Bytes > math.MaxInt64-16 {
		t.Fatal("用量异常")
	}
	cfg.MaxBytes = int64(info.State.Bytes) + 16
	_, err = s.js.UpdateStream(ctx, cfg)
	require.NoError(t, err)
	usage, err := s.Usage(ctx, 0)
	require.NoError(t, err)
	require.EqualValues(t, 16, usage.MaxBytes-usage.Bytes)
	_, err = s.Select(ctx, g, 2, "ingress", []byte("new"))
	require.True(t, mq.IsStreamFull(err), "%v", err)
	for range 2 {
		client := NewStoreFromJS(s.js)
		now, err := client.ReadGuard(ctx, epochID, 0)
		require.NoError(t, err)
		got, ok, err := client.Lookup(ctx, now, 1, "ingress")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, selected, got)
		for slot := range 64 {
			require.NoError(t, client.Verify(ctx, now, slot, []Plan{got}))
		}
	}
	next, err := s.AdvanceGuard(ctx, g, 1)
	require.NoError(t, err)
	ctrl, err := s.guardStream(ctx, g.Epoch)
	require.NoError(t, err)
	control, err := ctrl.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 65, control.State.Msgs)
	require.Error(t, ctrl.Purge(ctx, jetstream.WithPurgeSubject("ingest.control.>")))
	current, err := s.ReadGuard(ctx, g.Epoch, 0)
	require.NoError(t, err)
	require.Equal(t, next, current)
	n, err := s.Purge(ctx, next, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}
