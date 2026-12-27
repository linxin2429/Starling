//go:build integration

package testutil

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// endpoint 给会重启的 NATS 容器提供固定入口，换手测试可以叠加单向网络时延。
type endpoint struct {
	listener net.Listener
	latency  time.Duration
	mu       sync.RWMutex
	target   string
}

func newEndpoint(t *testing.T, target string, latency time.Duration) *endpoint {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	e := &endpoint{target: target, latency: latency, listener: ln}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() { e.forward(ctx, client) })
		}
	})
	t.Cleanup(func() {
		cancel()
		_ = ln.Close()
		wg.Wait()
	})
	return e
}

func (e *endpoint) setTarget(addr string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.target = addr
}

func (e *endpoint) addr() string { return e.listener.Addr().String() }

func (e *endpoint) forward(ctx context.Context, client net.Conn) {
	defer client.Close()
	e.mu.RLock()
	target := e.target
	e.mu.RUnlock()
	var d net.Dialer
	upstream, err := d.DialContext(ctx, "tcp", target)
	if err != nil {
		return
	}
	defer upstream.Close()
	closeBoth := func() { _ = client.Close(); _ = upstream.Close() }
	stop := context.AfterFunc(ctx, closeBoth)
	defer stop()
	var wg sync.WaitGroup
	wg.Go(func() { defer closeBoth(); e.pipe(client, upstream) })
	wg.Go(func() { defer closeBoth(); e.pipe(upstream, client) })
	wg.Wait()
}

func (e *endpoint) pipe(dst, src net.Conn) {
	if e.latency == 0 {
		_, _ = io.Copy(dst, src)
		return
	}
	_, _ = io.Copy(delayedWriter{dst, e.latency}, src)
}

type delayedWriter struct {
	dst     io.Writer
	latency time.Duration
}

func (w delayedWriter) Write(p []byte) (int, error) {
	<-time.After(w.latency)
	return w.dst.Write(p)
}
