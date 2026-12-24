package device

import (
	"context"
	"net"
	"runtime"
	"sync"
	"testing"

	"github.com/linxin2429/Starling/sdk/device-go/internal/peertest"
)

// BenchmarkIdleConnection 将一批空闲连接的净增内存换算为每台设备的成本。
// 在采样前准备好对端和两个方向的管道，采样后仍保持存活，以排除测试端开销。
func BenchmarkIdleConnection(b *testing.B) {
	for _, protocol := range []string{MQTT5, MQTT311} {
		b.Run(protocol, func(b *testing.B) {
			for range b.N {
				idle(b, protocol)
			}
		})
	}
}

func idle(b *testing.B, protocol string) {
	b.Helper()
	const n = 512
	conns := make([]net.Conn, n)
	peers := make([]*peertest.Peer, n)
	for i := range n {
		c, p := net.Pipe()
		conns[i], peers[i] = c, peertest.New(b, p)
	}
	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()
	var group sync.WaitGroup
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	goroutines := runtime.NumGoroutine()
	for i, p := range peers {
		c, err := New(config(protocol), WithDialer(func(context.Context, string, string) (net.Conn, error) { return conns[i], nil }))
		if err != nil {
			b.Fatal(err)
		}
		group.Go(func() { _ = c.Run(ctx) })
		p.Handshake()
		p.Accept(system + "#")
		if err = c.WaitOnline(ctx); err != nil {
			b.Fatal(err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	b.ReportMetric((float64(after.HeapAlloc)-float64(before.HeapAlloc))/n, "heap-B/conn")
	b.ReportMetric((float64(after.StackInuse)-float64(before.StackInuse))/n, "stack-B/conn")
	b.ReportMetric(float64(runtime.NumGoroutine()-goroutines)/n, "goroutines/conn")
	cancel()
	for _, p := range peers {
		p.Close()
	}
	group.Wait()
	runtime.KeepAlive(conns)
}
