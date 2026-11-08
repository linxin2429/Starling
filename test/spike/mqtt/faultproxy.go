package mqttspike

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

// FaultMode 是故障代理的工作模式。
type FaultMode int32

// 故障模式。
const (
	// FaultPass 正常双向转发。
	FaultPass FaultMode = iota
	// FaultBlackhole 双向丢弃数据但保持连接（模拟网络分区：请求超时、连接不立即断开）。
	FaultBlackhole
	// FaultDropResponses 转发客户端到服务端的数据、丢弃服务端回包（模拟「已持久化但 PubAck 丢失」）。
	FaultDropResponses
)

// FaultProxy 是放在接入节点与 NATS 之间的 TCP 代理，用于注入 JetStream 不可用的故障。
// 从故障模式切回 FaultPass 时断开现有连接（丢弃过数据的连接协议帧已不完整），客户端重连后恢复。
type FaultProxy struct {
	ln     net.Listener
	target string
	mode   atomic.Int32

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

// NewFaultProxy 在 127.0.0.1 的随机端口上启动代理，把连接转发到 target（host:port）。
func NewFaultProxy(ctx context.Context, target string) (*FaultProxy, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("mqttspike: 代理监听: %w", err)
	}
	p := &FaultProxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	p.wg.Add(1)
	go p.accept(context.WithoutCancel(ctx))
	return p, nil
}

// Addr 返回代理的监听地址（host:port）。
func (p *FaultProxy) Addr() string { return p.ln.Addr().String() }

// Mode 返回当前模式。
func (p *FaultProxy) Mode() FaultMode { return FaultMode(p.mode.Load()) }

// SetMode 切换模式；从故障模式恢复为 FaultPass 时断开全部现有连接。
func (p *FaultProxy) SetMode(m FaultMode) {
	prev := FaultMode(p.mode.Swap(int32(m)))
	if m == FaultPass && prev != FaultPass {
		p.closeConns()
	}
}

// Close 停止监听并断开全部连接。
func (p *FaultProxy) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	err := p.ln.Close()
	p.closeConns()
	p.wg.Wait()
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("mqttspike: 关闭代理: %w", err)
	}
	return nil
}

func (p *FaultProxy) closeConns() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		_ = c.Close() // 主动断开，错误无意义
	}
	clear(p.conns)
}

func (p *FaultProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *FaultProxy) accept(ctx context.Context) {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		var d net.Dialer
		server, err := d.DialContext(ctx, "tcp", p.target)
		if err != nil {
			_ = client.Close() // 目标不可达，拒绝本次连接
			continue
		}
		if !p.track(client) || !p.track(server) {
			_ = client.Close()
			_ = server.Close()
			return
		}
		p.wg.Add(2)
		go p.pipe(server, client, false)
		go p.pipe(client, server, true)
	}
}

// pipe 把 src 的数据转发到 dst；toClient 表示服务端到客户端方向。任一方向结束时关闭两端。
func (p *FaultProxy) pipe(dst, src net.Conn, toClient bool) {
	defer p.wg.Done()
	defer func() {
		_ = dst.Close()
		_ = src.Close()
		p.mu.Lock()
		delete(p.conns, dst)
		delete(p.conns, src)
		p.mu.Unlock()
	}()
	buf := make([]byte, 32<<10)
	for {
		nr, err := src.Read(buf)
		if nr > 0 && p.forward(toClient) {
			if _, werr := dst.Write(buf[:nr]); werr != nil {
				return
			}
		}
		if err != nil {
			return // EOF 或连接被关闭
		}
	}
}

func (p *FaultProxy) forward(toClient bool) bool {
	switch p.Mode() {
	case FaultBlackhole:
		return false
	case FaultDropResponses:
		return !toClient
	default:
		return true
	}
}
