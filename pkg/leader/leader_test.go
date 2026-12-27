package leader

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

const testTTL = time.Second

func connect(t *testing.T, url string) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(url, nats.ReconnectWait(20*time.Millisecond), nats.MaxReconnects(-1))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	return js
}

func newElector(t *testing.T, js jetstream.JetStream, id string, m *Metrics) *Elector {
	t.Helper()
	e, err := New(t.Context(), js, Config{Bucket: "leader_test", TTL: testTTL}, "outbox.device", id,
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))), WithMetrics(m))
	require.NoError(t, err)
	return e
}

// tracker 记录各实例的任期，用于校验互斥与 fencing 单调递增。
type tracker struct {
	mu      sync.Mutex
	active  map[string]bool
	overlap bool
	tokens  []uint64
	elected chan string
}

func newTracker() *tracker {
	return &tracker{active: map[string]bool{}, elected: make(chan string, 16)}
}

// onElected 返回实例 id 的 leader 工作函数：记录 fencing token，阻塞到 ctx 取消。
func (tr *tracker) onElected(e *Elector, id string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		tok, err := e.FencingToken(ctx)
		if err != nil {
			return err
		}
		tr.mu.Lock()
		for other, on := range tr.active {
			if on && other != id {
				tr.overlap = true
			}
		}
		tr.active[id] = true
		tr.tokens = append(tr.tokens, tok)
		tr.mu.Unlock()
		tr.elected <- id
		<-ctx.Done()
		tr.mu.Lock()
		tr.active[id] = false
		tr.mu.Unlock()
		return ctx.Err()
	}
}

func (tr *tracker) waitElected(t *testing.T) string {
	t.Helper()
	select {
	case id := <-tr.elected:
		return id
	case <-time.After(10 * time.Second):
		t.Fatal("10s 内没有实例当选")
		return ""
	}
}

func runElector(t *testing.T, e *Elector, fn func(context.Context) error) (cancel func(), result <-chan error) {
	t.Helper()
	ctx, cancelFn := context.WithCancel(context.Background())
	ch := make(chan error, 1)
	go func() { ch <- e.Run(ctx, fn) }()
	t.Cleanup(cancelFn)
	return cancelFn, ch
}

func TestConfig(t *testing.T) {
	t.Parallel()
	require.NoError(t, Config{}.Validate())
	require.ErrorContains(t, Config{TTL: time.Millisecond}.Validate(), "leader.ttl")
	c := Config{}.withDefaults()
	assert.Equal(t, DefaultBucket, c.Bucket)
	assert.Equal(t, DefaultTTL, c.TTL)
	assert.Equal(t, 1, c.Replicas)
}

func TestMutualExclusionResignAndFencing(t *testing.T) {
	t.Parallel()
	js := connect(t, mqtest.RunServer(t))
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	require.Same(t, m.isLeader, NewMetrics(reg).isLeader, "同一 Registry 复用收集器")
	tr := newTracker()
	a := newElector(t, js, "a", m)
	b := newElector(t, js, "b", m)

	cancelA, resA := runElector(t, a, tr.onElected(a, "a"))
	require.Equal(t, "a", tr.waitElected(t))
	runElector(t, b, tr.onElected(b, "b"))
	assert.True(t, a.IsLeader())
	assert.False(t, b.IsLeader())
	holder, err := b.Leader(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "a", holder)
	_, err = b.FencingToken(t.Context())
	require.ErrorIs(t, err, ErrNotLeader)

	// 续约若干次后 token 仍有效且递增。
	tok1, err := a.FencingToken(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		tok, err := a.FencingToken(t.Context())
		return err == nil && tok > tok1
	}, 5*time.Second, 20*time.Millisecond, "续约后 revision 增大")

	// a 退出时按 revision 让出，b 立即接任（不必等待租约过期）。
	cancelA()
	require.NoError(t, <-resA)
	require.Equal(t, "b", tr.waitElected(t))
	assert.False(t, a.IsLeader())

	tr.mu.Lock()
	defer tr.mu.Unlock()
	assert.False(t, tr.overlap, "任意时刻至多一个 leader")
	require.Len(t, tr.tokens, 2)
	assert.Greater(t, tr.tokens[1], tr.tokens[0], "fencing token 单调递增")
	assert.InDelta(t, 1, testutil.ToFloat64(m.transitions.WithLabelValues("outbox.device", "resigned")), 0)
}

func TestNetworkLossLosesLeadership(t *testing.T) {
	t.Parallel()
	url := mqtest.RunServer(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(url, "nats://"))
	jsA := connect(t, "nats://"+proxy.Addr())
	jsB := connect(t, url)
	m := NewMetrics(nil)
	tr := newTracker()
	a := newElector(t, jsA, "a", m)
	b := newElector(t, jsB, "b", m)

	lost := make(chan struct{})
	runElector(t, a, func(ctx context.Context) error {
		err := tr.onElected(a, "a")(ctx)
		close(lost)
		return err
	})
	require.Equal(t, "a", tr.waitElected(t))
	runElector(t, b, tr.onElected(b, "b"))

	proxy.Cut()
	select {
	case <-lost:
	case <-time.After(5 * time.Second):
		t.Fatal("断网后 leader 未在租约内放弃")
	}
	assert.False(t, a.IsLeader())
	require.Equal(t, "b", tr.waitElected(t), "租约过期后由其他实例接任")
	assert.InDelta(t, 1, testutil.ToFloat64(m.transitions.WithLabelValues("outbox.device", "lost")), 0)

	// 恢复网络后 a 重新参与竞选，但 b 持有租约，a 不会当选。
	proxy.Restore()
	require.Eventually(t, func() bool {
		holder, err := a.Leader(t.Context())
		return err == nil && holder == "b"
	}, 10*time.Second, 20*time.Millisecond)
	assert.False(t, a.IsLeader())

	tr.mu.Lock()
	defer tr.mu.Unlock()
	assert.False(t, tr.overlap)
	require.Len(t, tr.tokens, 2)
	assert.Greater(t, tr.tokens[1], tr.tokens[0])
}

func TestOnElectedErrorAndTakeover(t *testing.T) {
	t.Parallel()
	js := connect(t, mqtest.RunServer(t))
	a := newElector(t, js, "a", nil)
	boom := errors.New("boom")
	_, res := runElector(t, a, func(context.Context) error { return boom })
	select {
	case err := <-res:
		require.ErrorIs(t, err, boom)
	case <-time.After(10 * time.Second):
		t.Fatal("Run 未返回")
	}
	holder, err := a.Leader(t.Context())
	require.NoError(t, err)
	assert.Empty(t, holder, "返回前已让出租约")

	// onElected 正常返回：Run 让出租约并返回 nil。
	_, res = runElector(t, a, func(context.Context) error { return nil })
	require.NoError(t, <-res)
}

func TestLeaseStolenIsDetected(t *testing.T) {
	t.Parallel()
	js := connect(t, mqtest.RunServer(t))
	a := newElector(t, js, "a", nil)
	elected := make(chan struct{})
	lost := make(chan struct{})
	runElector(t, a, func(ctx context.Context) error {
		close(elected)
		<-ctx.Done()
		close(lost)
		return nil
	})
	<-elected
	kv, err := js.KeyValue(t.Context(), "leader_test")
	require.NoError(t, err)
	// 模拟租约被他人覆盖：fencing 校验立即失败，下一次续约失败后取消 onElected。
	_, err = kv.Put(t.Context(), "outbox.device", []byte("intruder"))
	require.NoError(t, err)
	_, err = a.FencingToken(t.Context())
	require.ErrorIs(t, err, ErrNotLeader)
	select {
	case <-lost:
	case <-time.After(5 * time.Second):
		t.Fatal("租约被覆盖后未失去 leadership")
	}
}

func TestNewErrors(t *testing.T) {
	t.Parallel()
	js := connect(t, mqtest.RunServer(t))
	_, err := New(t.Context(), js, Config{TTL: time.Millisecond}, "k", "a")
	require.Error(t, err)
	_, err = New(t.Context(), js, Config{Bucket: "b1", TTL: testTTL}, "k", "")
	require.ErrorContains(t, err, "identity")
	_, err = New(t.Context(), js, Config{Bucket: "b1", TTL: testTTL}, "k", "a")
	require.NoError(t, err)
	_, err = New(t.Context(), js, Config{Bucket: "b1", TTL: 2 * testTTL}, "k", "a")
	require.ErrorContains(t, err, "不一致", "已存在的 bucket TTL 与配置不同")
	_, err = New(t.Context(), js, Config{Bucket: "b1", TTL: testTTL}, "bad key*", "a")
	require.Error(t, err)
	_, err = New(t.Context(), js, Config{Bucket: "bad bucket", TTL: testTTL}, "k", "a")
	require.Error(t, err)

	// 不带删除标记的同名 bucket（例如手工创建）被拒绝。
	_, err = js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: "plain", TTL: testTTL})
	require.NoError(t, err)
	_, err = New(t.Context(), js, Config{Bucket: "plain", TTL: testTTL}, "k", "a")
	require.ErrorContains(t, err, "LimitMarkerTTL")
}

func TestEnsureAndVerifyBucket(t *testing.T) {
	t.Parallel()
	js := connect(t, mqtest.RunServer(t))
	ctx := t.Context()

	// 尚未创建：只校验时报错，不会顺带创建。
	_, err := VerifyBucket(ctx, js, Config{})
	require.ErrorIs(t, err, jetstream.ErrBucketNotFound)
	_, err = js.KeyValue(ctx, DefaultBucket)
	require.ErrorIs(t, err, jetstream.ErrBucketNotFound)

	// 零值配置取默认 bucket 与 TTL；重复执行幂等。
	for range 2 {
		kv, err := EnsureBucket(ctx, js, Config{})
		require.NoError(t, err)
		assert.Equal(t, DefaultBucket, kv.Bucket())
	}
	kv, err := VerifyBucket(ctx, js, Config{})
	require.NoError(t, err)
	st, err := kv.Status(ctx)
	require.NoError(t, err)
	assert.Equal(t, DefaultTTL, st.TTL())
	assert.Equal(t, DefaultTTL, st.LimitMarkerTTL())
	s, err := js.Stream(ctx, "KV_"+DefaultBucket)
	require.NoError(t, err)
	assert.Equal(t, 1, s.CachedInfo().Config.Replicas)

	// 预建的 bucket 可被 New 直接使用。
	_, err = New(ctx, js, Config{}, "outbox.iam", "a")
	require.NoError(t, err)

	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{name: "TTL 不一致", cfg: Config{TTL: 2 * DefaultTTL}, want: "不一致"},
		{name: "TTL 过短", cfg: Config{TTL: time.Millisecond}, want: "不能小于"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := EnsureBucket(ctx, js, tt.cfg)
			require.ErrorContains(t, err, tt.want)
			_, err = VerifyBucket(ctx, js, tt.cfg)
			require.ErrorContains(t, err, tt.want)
		})
	}

	// 手工创建、未开启删除标记的 bucket 校验失败。
	_, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "manual", TTL: DefaultTTL})
	require.NoError(t, err)
	_, err = VerifyBucket(ctx, js, Config{Bucket: "manual"})
	require.ErrorContains(t, err, "LimitMarkerTTL")
}

func TestRunCanceledWhileWaiting(t *testing.T) {
	t.Parallel()
	js := connect(t, mqtest.RunServer(t))
	a := newElector(t, js, "a", nil)
	b := newElector(t, js, "b", nil)
	tr := newTracker()
	runElector(t, a, tr.onElected(a, "a"))
	tr.waitElected(t)
	cancelB, resB := runElector(t, b, tr.onElected(b, "b"))
	cancelB()
	select {
	case err := <-resB:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("等待中的实例未响应取消")
	}
}

// replyGate 在服务端已写入租约、客户端尚未收到应答时阻塞一次读取，精确控制在途取消的时刻。
type replyGate struct {
	active  atomic.Bool
	blocked chan struct{}
	release chan struct{}
}

func (g *replyGate) Dial(network, address string) (net.Conn, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	c, err := d.DialContext(context.Background(), network, address)
	if err != nil {
		return nil, err
	}
	return &gatedConn{Conn: c, gate: g}, nil
}

type gatedConn struct {
	net.Conn
	gate *replyGate
}

func (c *gatedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.gate.active.CompareAndSwap(true, false) {
		close(c.gate.blocked)
		<-c.gate.release
	}
	return n, err
}

func TestCancelInFlight(t *testing.T) {
	for _, tt := range []struct {
		name  string
		renew bool
	}{
		{name: "campaign"},
		{name: "renew", renew: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			url := mqtest.RunServer(t)
			g := &replyGate{blocked: make(chan struct{}), release: make(chan struct{})}
			nc, err := nats.Connect(url, nats.SetCustomDialer(g))
			require.NoError(t, err)
			t.Cleanup(nc.Close)
			release := sync.OnceFunc(func() { close(g.release) })
			t.Cleanup(release)
			js, err := jetstream.New(nc)
			require.NoError(t, err)
			fake := clock.NewFake(time.Unix(0, 0).UTC())
			e, err := New(t.Context(), js, Config{}, "shard-00.scheduler", "a", WithClock(fake))
			require.NoError(t, err)
			peer, err := New(t.Context(), connect(t, url), Config{}, e.key, "b")
			require.NoError(t, err)
			var elected atomic.Bool
			g.active.Store(!tt.renew)
			cancel, done := runElector(t, e, func(ctx context.Context) error {
				elected.Store(true)
				<-ctx.Done()
				return ctx.Err()
			})
			if tt.renew {
				require.Eventually(t, func() bool { return elected.Load() && fake.Waiters() == 1 }, 5*time.Second, time.Millisecond)
				g.active.Store(true)
				fake.Advance(DefaultTTL / 3)
			}
			select {
			case <-g.blocked:
			case <-time.After(5 * time.Second):
				t.Fatal("没有收到服务端写入应答")
			}
			holder, err := peer.Leader(t.Context())
			require.NoError(t, err)
			require.Equal(t, "a", holder)
			cancel()
			release()
			select {
			case err = <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("未在取消后及时退出")
			}
			assert.Equal(t, tt.renew, elected.Load(), "取消在途竞选后不应开始任期")
			assert.False(t, e.IsLeader())
			holder, err = peer.Leader(t.Context())
			require.NoError(t, err)
			assert.Empty(t, holder, "退出时必须按最新 revision 删除租约，不能等待 TTL 过期")
		})
	}
}
