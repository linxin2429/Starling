// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2022 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package listeners

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"os"
	"testing"
	"time"

	"log/slog"

	"github.com/stretchr/testify/require"
)

const testAddr = "127.0.0.1:0"

var (
	basicConfig = Config{ID: "t1", Address: testAddr}

	logger = slog.New(slog.NewTextHandler(os.Stdout, nil))
)

// httpTestConfig 只在回环地址分配端口，避免与开发环境或并行执行的测试冲突。
func httpTestConfig(t *testing.T) Config {
	t.Helper()
	ln, err := net.Listen("tcp", testAddr)
	require.NoError(t, err)
	cfg := basicConfig
	cfg.Address = ln.Addr().String()
	require.NoError(t, ln.Close())
	return cfg
}

func httpTLSConfig(t *testing.T) Config {
	t.Helper()
	cfg := testTLSConfig(t)
	cfg.Address = httpTestConfig(t).Address
	return cfg
}

func waitForHTTP(t *testing.T, addr string) {
	t.Helper()
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			return false
		}
		return conn.Close() == nil
	}, 5*time.Second, time.Millisecond)
}

// testTLSConfig 为每次测试生成独立的临时证书，避免在源码中保存私钥。
func testTLSConfig(t *testing.T) Config {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		DNSNames:     []string{"localhost"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	require.NoError(t, err)
	cfg := basicConfig
	cfg.TLSConfig = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
	return cfg
}

func TestNew(t *testing.T) {
	l := New()
	require.NotNil(t, l.internal)
}

func TestAddListener(t *testing.T) {
	l := New()
	l.Add(NewMockListener("t1", testAddr))
	require.Contains(t, l.internal, "t1")
}

func TestGetListener(t *testing.T) {
	l := New()
	l.Add(NewMockListener("t1", testAddr))
	l.Add(NewMockListener("t2", testAddr))
	require.Contains(t, l.internal, "t1")
	require.Contains(t, l.internal, "t2")

	g, ok := l.Get("t1")
	require.True(t, ok)
	require.Equal(t, g.ID(), "t1")
}

func TestLenListener(t *testing.T) {
	l := New()
	l.Add(NewMockListener("t1", testAddr))
	l.Add(NewMockListener("t2", testAddr))
	require.Contains(t, l.internal, "t1")
	require.Contains(t, l.internal, "t2")
	require.Equal(t, 2, l.Len())
}

func TestDeleteListener(t *testing.T) {
	l := New()
	l.Add(NewMockListener("t1", testAddr))
	require.Contains(t, l.internal, "t1")
	l.Delete("t1")
	_, ok := l.Get("t1")
	require.False(t, ok)
	require.Nil(t, l.internal["t1"])
}

// checkSocketClose 先等待实际连接进入回调，再验证监听器关闭及 Serve 退出。
func checkSocketClose(t *testing.T, l Listener, establishErr error) {
	t.Helper()
	defer l.Close(MockCloser)
	accepted := make(chan string, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.Serve(func(id string, c net.Conn) error {
			_ = c.Close()
			accepted <- id
			return establishErr
		})
	}()
	conn, err := net.DialTimeout(l.Protocol(), l.Address(), 3*time.Second)
	require.NoError(t, err)
	defer conn.Close()
	select {
	case id := <-accepted:
		require.Equal(t, l.ID(), id)
	case <-time.After(3 * time.Second):
		t.Fatal("监听器未接受测试连接")
	}
	var closed string
	l.Close(func(id string) { closed = id })
	require.Equal(t, l.ID(), closed)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("关闭后 Serve 未退出")
	}
}

// waitServing 等待异步启动的监听器实际进入 Serve，再测试 Close 与关闭回调。
func waitServing(t *testing.T, l *Listeners, ids ...string) {
	t.Helper()
	for _, id := range ids {
		listener, ok := l.Get(id)
		require.True(t, ok)
		require.Eventually(t, listener.(*MockListener).IsServing, 3*time.Second, time.Millisecond)
	}
}

func TestServeListener(t *testing.T) {
	l := New()
	l.Add(NewMockListener("t1", testAddr))
	l.Serve("t1", MockEstablisher)
	waitServing(t, l, "t1")

	l.Close("t1", MockCloser)
	require.False(t, l.internal["t1"].(*MockListener).IsServing())
}

func TestServeAllListeners(t *testing.T) {
	l := New()
	l.Add(NewMockListener("t1", testAddr))
	l.Add(NewMockListener("t2", testAddr))
	l.Add(NewMockListener("t3", testAddr))
	l.ServeAll(MockEstablisher)
	waitServing(t, l, "t1", "t2", "t3")

	l.Close("t1", MockCloser)
	l.Close("t2", MockCloser)
	l.Close("t3", MockCloser)

	require.False(t, l.internal["t1"].(*MockListener).IsServing())
	require.False(t, l.internal["t2"].(*MockListener).IsServing())
	require.False(t, l.internal["t3"].(*MockListener).IsServing())
}

func TestCloseListener(t *testing.T) {
	l := New()
	mocked := NewMockListener("t1", testAddr)
	l.Add(mocked)
	l.Serve("t1", MockEstablisher)
	waitServing(t, l, "t1")
	var closed bool
	l.Close("t1", func(id string) {
		closed = true
	})
	require.True(t, closed)
	require.False(t, mocked.IsServing())
}

func TestCloseAllListeners(t *testing.T) {
	l := New()
	l.Add(NewMockListener("t1", testAddr))
	l.Add(NewMockListener("t2", testAddr))
	l.Add(NewMockListener("t3", testAddr))
	l.ServeAll(MockEstablisher)
	waitServing(t, l, "t1", "t2", "t3")

	closed := make(map[string]bool)
	l.CloseAll(func(id string) {
		closed[id] = true
	})
	require.Contains(t, closed, "t1")
	require.Contains(t, closed, "t2")
	require.Contains(t, closed, "t3")
	require.True(t, closed["t1"])
	require.True(t, closed["t2"])
	require.True(t, closed["t3"])
	for _, id := range []string{"t1", "t2", "t3"} {
		require.False(t, l.internal[id].(*MockListener).IsServing())
	}
}
