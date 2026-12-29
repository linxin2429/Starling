// Package mqtest 提供消息相关测试的辅助工具（不计入覆盖率，TEST-06）：
//
//   - RunServer：进程内启动开启 JetStream 的 NATS 服务器，单元测试无需 Docker；
//   - WaitPending：等待并核对消费者的待投递数；
//   - Proxy：可随时切断与恢复的 TCP 代理，用于模拟断网；
//   - 集成测试（-tags integration）使用的 testcontainers 容器见 containers.go，镜像版本统一取自 testutil/images.go。
package mqtest

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
)

// RunServer 在进程内启动开启 JetStream 的 NATS 服务器（随机端口、临时存储目录），返回客户端地址。
// 测试结束时自动关闭。
func RunServer(tb testing.TB) string {
	tb.Helper()
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      server.RANDOM_PORT,
		JetStream: true,
		StoreDir:  tb.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	}
	s, err := server.NewServer(opts)
	if err != nil {
		tb.Fatalf("mqtest: 创建 NATS 服务器: %v", err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		s.Shutdown()
		tb.Fatal("mqtest: NATS 服务器未在 10s 内就绪")
	}
	tb.Cleanup(func() {
		s.Shutdown()
		s.WaitForShutdown()
	})
	return s.ClientURL()
}

// WaitPending 等待消费者的待投递数达到 want，并核对没有多出的消息。
// 服务端先回复发布确认，再由另一个协程更新已有消费者的计数，因此收到确认后立即查询可能读到旧值。
func WaitPending(tb testing.TB, c jetstream.Consumer, want uint64) *jetstream.ConsumerInfo {
	tb.Helper()
	ctx, cancel := context.WithTimeout(tb.Context(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	var last uint64
	for {
		info, err := c.Info(ctx)
		if err != nil {
			tb.Fatalf("mqtest: 查询消费者（待投递 %d，期望 %d）: %v", last, want, err)
		}
		if last = info.NumPending; last == want {
			return info
		}
		if last > want {
			tb.Fatalf("mqtest: 消费者 %s 待投递 %d，期望 %d", info.Name, last, want)
		}
		select {
		case <-ctx.Done():
			tb.Fatalf("mqtest: 消费者 %s 待投递 %d，期望 %d", info.Name, last, want)
		case <-ticker.C:
		}
	}
}

// Proxy 是可切断的 TCP 代理：Cut 断开全部现有连接并拒绝新连接，Restore 恢复转发；Hang 使现有连接停止转发但不断开。
type Proxy struct {
	ln     net.Listener
	target string
	done   chan struct{}

	mu    sync.Mutex
	cut   bool
	conns map[net.Conn]struct{}
	hung  map[net.Conn]struct{}
	wg    sync.WaitGroup
}

// NewProxy 在本机随机端口启动代理，把连接转发到 target（host:port）；测试结束时自动关闭。
func NewProxy(tb testing.TB, target string) *Proxy {
	tb.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("mqtest: 代理监听: %v", err)
	}
	p := &Proxy{
		ln: ln, target: target, done: make(chan struct{}),
		conns: map[net.Conn]struct{}{}, hung: map[net.Conn]struct{}{},
	}
	p.wg.Add(1)
	go p.accept()
	tb.Cleanup(p.close)
	return p
}

// Addr 返回代理监听地址（host:port）。
func (p *Proxy) Addr() string { return p.ln.Addr().String() }

// Cut 断开全部现有连接，之后的新连接会被立即关闭（模拟断网）。
func (p *Proxy) Cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = true
	for c := range p.conns {
		_ = c.Close()
	}
}

// Restore 恢复转发。
func (p *Proxy) Restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = false
}

// Hang 使现有连接停止收发但不断开（模拟服务端主机挂起），之后的新连接照常转发（相当于集群中的其他节点）。
func (p *Proxy) Hang() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		p.hung[c] = struct{}{}
	}
}

func (p *Proxy) isHung(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.hung[c]
	return ok
}

func (p *Proxy) close() {
	close(p.done)
	_ = p.ln.Close()
	p.Cut()
	p.wg.Wait()
}

// source 在连接被挂起后不再读取，直到代理关闭。
type source struct {
	net.Conn
	p *Proxy
}

func (s source) Read(b []byte) (int, error) {
	if s.p.isHung(s.Conn) {
		<-s.p.done
	}
	return s.Conn.Read(b)
}

func (p *Proxy) accept() {
	defer p.wg.Done()
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.cut {
			p.mu.Unlock()
			_ = c.Close()
			continue
		}
		var d net.Dialer
		up, err := d.DialContext(context.Background(), "tcp", p.target)
		if err != nil {
			p.mu.Unlock()
			_ = c.Close()
			continue
		}
		p.conns[c], p.conns[up] = struct{}{}, struct{}{}
		p.mu.Unlock()
		p.wg.Add(2)
		go p.pipe(c, up)
		go p.pipe(up, c)
	}
}

func (p *Proxy) pipe(dst, src net.Conn) {
	defer p.wg.Done()
	_, _ = io.Copy(dst, source{Conn: src, p: p}) // 连接被切断属于预期行为，错误无需处理
	_ = dst.Close()
	_ = src.Close()
	p.mu.Lock()
	delete(p.conns, dst)
	delete(p.conns, src)
	p.mu.Unlock()
}
