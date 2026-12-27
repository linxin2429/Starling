package mq

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestConnectAndCheck(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	assert.NotNil(t, env.conn.NATS())
	assert.NotNil(t, env.conn.JetStream())
	assert.Equal(t, 2, env.conn.Config().Partitions)
	assert.NotNil(t, env.conn.Metrics())
	assert.NotNil(t, env.conn.Logger())
	assert.NotNil(t, env.conn.Clock())
	chk := env.conn.Checker()
	assert.Equal(t, "nats", chk.Name())
	require.NoError(t, chk.Check(t.Context()))
	assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.connected), 0)

	require.NoError(t, env.conn.Close(t.Context()))
	require.NoError(t, env.conn.Close(t.Context()), "重复关闭无副作用")
	require.Error(t, chk.Check(t.Context()))
	assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.connEvents.WithLabelValues(eventClosed)), 0)
}

func TestConnectErrors(t *testing.T) {
	t.Parallel()
	_, err := Connect(t.Context(), Config{})
	require.ErrorContains(t, err, "配置非法")

	cfg := DefaultConfig()
	cfg.Servers = []string{"nats://127.0.0.1:1"}
	cfg.ConnectTimeout = 200 * time.Millisecond
	_, err = Connect(t.Context(), cfg, WithLogger(quietLogger()))
	require.ErrorContains(t, err, "连接 NATS")

	cfg.NKeySeed = "not-a-seed"
	_, err = Connect(t.Context(), cfg)
	require.ErrorContains(t, err, "nkey_seed")

	cfg.NKeySeed = ""
	cfg.TLS = TLSConfig{Enabled: true, CAPath: filepath.Join(t.TempDir(), "missing.pem")}
	_, err = Connect(t.Context(), cfg)
	require.ErrorContains(t, err, "CA 证书")
}

func TestConnectJetStreamCheckFails(t *testing.T) {
	t.Parallel()
	// ctx 已取消：建连成功，但启动时的 JetStream 可用性校验（AccountInfo）失败，连接被关闭。
	url := mqtest.RunServer(t)
	cfg := DefaultConfig()
	cfg.Servers = []string{url}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := Connect(ctx, cfg, WithLogger(quietLogger()))
	require.ErrorContains(t, err, "JetStream 不可用")
}

func TestConnOptionsAuthAndTLS(t *testing.T) {
	t.Parallel()
	kp, err := nkeys.CreateUser()
	require.NoError(t, err)
	seed, err := kp.Seed()
	require.NoError(t, err)

	dir := t.TempDir()
	caPath, certPath, keyPath := writeTestCert(t, dir)
	creds := filepath.Join(dir, "x.creds")
	credsBody := "-----BEGIN NATS USER JWT-----\neyJhbGciOiJlZDI1NTE5In0.e30.c2ln\n------END NATS USER JWT------\n\n" +
		"-----BEGIN USER NKEY SEED-----\n" + string(seed) + "\n------END USER NKEY SEED------\n"
	require.NoError(t, os.WriteFile(creds, []byte(credsBody), 0o600))
	badCA := filepath.Join(dir, "bad.pem")
	require.NoError(t, os.WriteFile(badCA, []byte("not a cert"), 0o600))

	tests := []struct {
		name    string
		mut     func(*Config)
		wantErr string
		check   func(t *testing.T, o *nats.Options)
	}{
		{"nkey", func(c *Config) { c.NKeySeed = string(seed) }, "", func(t *testing.T, o *nats.Options) {
			pub, _ := kp.PublicKey()
			assert.Equal(t, pub, o.Nkey)
			assert.NotNil(t, o.SignatureCB)
		}},
		{"creds", func(c *Config) { c.CredsPath = creds }, "", func(t *testing.T, o *nats.Options) {
			assert.NotNil(t, o.UserJWT)
		}},
		{"token", func(c *Config) { c.Token = "t" }, "", func(t *testing.T, o *nats.Options) {
			assert.Equal(t, "t", o.Token)
		}},
		{"user", func(c *Config) { c.User, c.Password = "u", "p" }, "", func(t *testing.T, o *nats.Options) {
			assert.Equal(t, "u", o.User)
			assert.Equal(t, "p", o.Password)
		}},
		{"tls", func(c *Config) {
			c.TLS = TLSConfig{Enabled: true, CAPath: caPath, CertPath: certPath, KeyPath: keyPath, ServerName: "x"}
		}, "", func(t *testing.T, o *nats.Options) {
			assert.True(t, o.Secure)
			assert.Equal(t, "x", o.TLSConfig.ServerName)
			assert.Len(t, o.TLSConfig.Certificates, 1)
			assert.NotNil(t, o.TLSConfig.RootCAs)
		}},
		{"tls 无效 CA", func(c *Config) { c.TLS = TLSConfig{Enabled: true, CAPath: badCA} }, "没有有效证书", nil},
		{"tls 无效证书", func(c *Config) {
			c.TLS = TLSConfig{Enabled: true, CertPath: caPath, KeyPath: badCA}
		}, "客户端证书", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig().withDefaults()
			tt.mut(&cfg)
			c := &Conn{cfg: cfg}
			opts, err := c.natsOptions()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			o := nats.GetDefaultOptions()
			for _, opt := range opts {
				require.NoError(t, opt(&o))
			}
			assert.Equal(t, cfg.ConnectTimeout, o.Timeout)
			assert.Equal(t, -1, o.MaxReconnect)
			tt.check(t, &o)
		})
	}
}

func TestConnectionEvents(t *testing.T) {
	t.Parallel()
	url := mqtest.RunServer(t)
	proxy := mqtest.NewProxy(t, url[len("nats://"):])
	env := newEnvAt(t, "nats://"+proxy.Addr())
	var (
		mu     sync.Mutex
		events []ConnEvent
	)
	seen := func(kind ConnEventKind) bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.ContainsFunc(events, func(e ConnEvent) bool { return e.Kind == kind })
	}
	unwatch := env.conn.Watch(func(e ConnEvent) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	})
	removed := env.conn.Watch(func(ConnEvent) { t.Error("已取消的回调不应被调用") })
	removed()
	proxy.Cut()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(env.conn.metrics.connEvents.WithLabelValues(eventDisconnected)) >= 1
	}, 5*time.Second, 10*time.Millisecond)
	assert.Error(t, env.conn.Checker().Check(t.Context()))
	proxy.Restore()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(env.conn.metrics.connEvents.WithLabelValues(eventReconnected)) >= 1
	}, 10*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return env.conn.Checker().Check(t.Context()) == nil },
		5*time.Second, 10*time.Millisecond)

	env.conn.onAsyncError(nil, &nats.Subscription{Subject: "x"}, nats.ErrSlowConsumer)
	env.conn.onAsyncError(nil, nil, errors.New("x"))
	assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.connEvents.WithLabelValues(eventSlowConsumer)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.connEvents.WithLabelValues(eventError)), 0)

	require.Eventually(t, func() bool { return seen(ConnReconnected) }, 5*time.Second, 10*time.Millisecond)
	assert.True(t, seen(ConnDisconnected))
	mu.Lock()
	assert.Contains(t, events, ConnEvent{Kind: ConnSlowConsumer, Subject: "x"})
	n := len(events)
	mu.Unlock()
	unwatch()
	env.conn.onAsyncError(nil, &nats.Subscription{Subject: "y"}, nats.ErrSlowConsumer)
	mu.Lock()
	assert.Len(t, events, n, "取消注册后不再回调")
	mu.Unlock()
}

func TestConnClosedChannel(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	select {
	case <-env.conn.Closed():
		t.Fatal("连接未关闭时 Closed 不可读")
	default:
	}
	require.NoError(t, env.conn.Close(t.Context()))
	select {
	case <-env.conn.Closed():
	case <-time.After(5 * time.Second):
		t.Fatal("Close 后 Closed 应可读")
	}
}

func TestCloseTimeout(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	// ctx 已取消：可能来不及等待 drain 完成，必须强制关闭且不阻塞。
	_ = env.conn.Close(ctx)
	require.Eventually(t, env.conn.nc.IsClosed, 5*time.Second, 10*time.Millisecond)
}

func TestMetricsRegisterShared(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m1 := NewMetrics(reg)
	m2 := NewMetrics(reg)
	m1.OutboxPending("a").Set(3)
	assert.InDelta(t, 3, testutil.ToFloat64(m2.OutboxPending("a")), 0, "重复创建时复用已注册的收集器")
	m2.OutboxLag("a").Set(1)
	m2.OutboxRelayed("a", "published").Inc()
	assert.InDelta(t, 1, testutil.ToFloat64(m1.OutboxRelayed("a", "published")), 0)

	conflict := prometheus.NewRegistry()
	conflict.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_mq_connected", Help: "x", ConstLabels: prometheus.Labels{"a": "b"}}))
	assert.Panics(t, func() { NewMetrics(conflict) })
}

// writeTestCert 生成自签名证书与私钥，返回 CA、证书、私钥路径（CA 即证书本身）。
func writeTestCert(t *testing.T, dir string) (caPath, certPath, keyPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "x"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, DNSNames: []string{"x"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, certPath, keyPath
}

func TestFlushAndSubscription(t *testing.T) {
	t.Parallel()
	checkSubscription(t, newEnv(t))
}

func checkSubscription(t *testing.T, env *testEnv) {
	t.Helper()
	ctx := t.Context()
	sender, err := nats.Connect(env.url)
	require.NoError(t, err)
	defer sender.Close()
	started := make(chan struct{})
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	defer release()
	received := 0
	sub, err := env.conn.Subscribe(ctx, RealtimeFilter(tenantA), SubscribeOptions{PendingMsgs: 1}, func(context.Context, *Message) {
		received++
		if received == 1 {
			close(started)
			<-unblock
		}
	})
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, env.conn.Flush(canceled), context.Canceled)
	require.NoError(t, env.conn.Flush(ctx))
	subject := RealtimeSubject(tenantA, "prop")
	require.NoError(t, sender.Publish(subject, nil))
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("Flush 后另一连接发布的首条消息未到达")
	}
	// 阻住处理器，等待全部消息到达后再排空，计数应等于实际丢弃条数。
	const n = 10
	for range n {
		require.NoError(t, sender.Publish(subject, nil))
	}
	require.NoError(t, sender.Flush())
	require.NoError(t, env.conn.Flush(ctx))
	dropped, err := sub.Dropped()
	require.NoError(t, err)
	require.Positive(t, dropped)
	require.NoError(t, sub.Drain())
	select {
	case <-sub.Closed():
		t.Fatal("回调尚未返回，订阅不应关闭")
	default:
	}
	release()
	select {
	case <-sub.Closed():
		assert.Equal(t, n+1, dropped+received)
	case <-time.After(5 * time.Second):
		t.Fatal("未完成订阅排空")
	}
	_, err = sub.Dropped()
	require.ErrorIs(t, err, nats.ErrBadSubscription)
}

// TestPublishDuringServerHang 覆盖服务端主机挂起（连接未断开、不再读取数据）：发送缓冲写满后，发布不得长期等待连接锁，
// 应放弃该连接并重连到可用节点。
func TestPublishDuringServerHang(t *testing.T) {
	t.Parallel()
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(mqtest.RunServer(t), "nats://"))
	env := newEnvAt(t, "nats://"+proxy.Addr())
	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, TasksStream(StreamOptions{})))
	pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})

	proxy.Hang()
	body := make([]byte, 512<<10)
	var longest time.Duration
	for range 64 { // 共 32 MiB，超过两端的套接字缓冲
		start := time.Now()
		_ = env.conn.nc.Publish("fill", body) // 写超时或重连缓冲已满时返回错误，这里只关心耗时
		longest = max(longest, time.Since(start))
	}
	assert.Less(t, longest, 2*writeTimeout, "单次发布等待套接字的时间")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := pub.Publish(ctx, taskEvent("iot.svc.job.ok.v1"))
		assert.NoError(c, err)
	}, 20*time.Second, 50*time.Millisecond, "重连后恢复发布")
}
