package broadcast

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// gatedReset 让用例在最后一个缓存重置完成前检查就绪状态。
type gatedReset struct {
	*fakeHandler
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedReset) Reset() {
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
	g.fakeHandler.Reset()
}

func assertNotReady(t *testing.T, b *Broadcast) {
	t.Helper()
	select {
	case <-b.Ready():
		t.Fatal("广播尚未就绪就关闭了通知通道")
	default:
	}
}

func TestBroadcastReady(t *testing.T) {
	t.Parallel()
	url := mqtest.RunServer(t)
	conn := connect(t, url)
	pub, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(pub.Close)
	a, b := &fakeHandler{subject: subjectA}, &fakeHandler{subject: subjectB}
	g := &gatedReset{fakeHandler: b, entered: make(chan struct{}), release: make(chan struct{})}
	bc, err := New(conn, discard(), testConfig, []Handler{a, g})
	require.NoError(t, err)
	assertNotReady(t, bc)
	ready := bc.Ready()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- bc.Run(ctx) }()
	release := sync.OnceFunc(func() { close(g.release) })
	t.Cleanup(func() { release(); cancel(); assert.NoError(t, <-done) })
	select {
	case <-g.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("未进入最后一个处理器的重置")
	}
	assertNotReady(t, bc)
	release()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("订阅确认且重置完成后仍未就绪")
	}
	assert.Equal(t, ready, bc.Ready())
	e := env{pub: pub}
	for _, h := range []*fakeHandler{a, b} {
		_, resets := h.state()
		require.Equal(t, 1, resets)
		e.publish(t, h.Subject(), typeA, tenantA, tenantA, wrapperspb.String("first"))
		require.Eventually(t, func() bool {
			values, _ := h.state()
			return len(values) == 1 && values[0] == "first"
		}, 3*time.Second, 5*time.Millisecond)
	}
}

func TestBroadcastReadyCancellation(t *testing.T) {
	t.Parallel()
	conn := connect(t, mqtest.RunServer(t))
	h := &fakeHandler{subject: subjectA}
	bc, err := New(conn, discard(), testConfig, []Handler{h})
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, bc.Run(canceled), context.Canceled)
	assertNotReady(t, bc)
	// 首次成功后重新启动仍必须重置缓存，启动信号只关闭一次。
	for want := 1; want <= 2; want++ {
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- bc.Run(ctx) }()
		ok := assert.Eventually(t, func() bool {
			_, n := h.state()
			select {
			case <-bc.Ready():
				return n == want
			default:
				return false
			}
		}, 3*time.Second, 5*time.Millisecond)
		stop()
		require.NoError(t, <-done)
		require.True(t, ok)
	}
}

func TestBroadcastReadyPermissionDenied(t *testing.T) {
	t.Parallel()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true, NoLog: true,
		NoAuthUser: "subscriber",
		Users: []*server.User{{Username: "subscriber", Permissions: &server.Permissions{
			Subscribe: &server.SubjectPermission{Deny: []string{subjectB}},
		}}},
	})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	require.True(t, srv.ReadyForConnections(5*time.Second))
	conn := connect(t, srv.ClientURL())
	a, b := &fakeHandler{subject: subjectA}, &fakeHandler{subject: subjectB}
	bc, err := New(conn, discard(), testConfig, []Handler{a, b})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorIs(t, bc.Run(ctx), nats.ErrPermissionViolation)
	assertNotReady(t, bc)
	for _, h := range []*fakeHandler{a, b} {
		_, n := h.state()
		assert.Zero(t, n, "部分订阅成功时不能重置缓存")
	}
	// 已有的异步错误不能阻止随后独立的合法订阅。
	confirm := conn.SubscriptionBarrier()
	sub, err := conn.NATS().SubscribeSync(subjectA)
	require.NoError(t, err)
	require.NoError(t, confirm(ctx))
	require.NoError(t, sub.Unsubscribe())
}
