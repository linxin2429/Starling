package transport

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho/log"
)

// pinger 在包的收发路径上只更新时间戳。定时器在较早一个方向空闲满一个间隔后发送心跳，
// 写入也可能阻塞，因此发出前先安排超时回收。Close 会等待所有正在写入的定时器返回。
type pinger struct {
	mu              sync.Mutex
	active          sync.WaitGroup
	timer           *time.Timer
	sent, received  time.Time
	interval        time.Duration
	pending, closed bool
	wire            net.Conn
	abort           func(error)
}

func (p *pinger) Run(_ context.Context, c net.Conn, keepAlive uint16) error {
	if keepAlive == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wire = c
	p.interval = time.Duration(keepAlive) * time.Second
	now := time.Now()
	p.sent, p.received = now, now
	p.timer = time.AfterFunc(p.interval, p.tick)
	return nil
}

func (p *pinger) stop() {
	p.mu.Lock()
	p.closed = true
	if p.timer != nil {
		p.timer.Stop()
	}
	p.mu.Unlock()
	p.active.Wait()
}

func (p *pinger) tick() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	if p.pending {
		p.mu.Unlock()
		p.abort(ErrPing)
		return
	}
	last := p.sent
	if p.received.Before(last) {
		last = p.received
	}
	if wait := time.Until(last.Add(p.interval)); wait > 0 {
		p.timer.Reset(wait)
		p.mu.Unlock()
		return
	}
	p.pending = true
	p.sent = time.Now()
	p.timer.Reset(p.interval)
	p.active.Add(1)
	p.mu.Unlock()
	defer p.active.Done()
	if _, err := packets.NewControlPacket(packets.PINGREQ).WriteTo(p.wire); err != nil {
		p.abort(ErrLost)
	}
}

func (p *pinger) PacketSent() {
	p.mu.Lock()
	p.sent = time.Now()
	p.mu.Unlock()
}

func (p *pinger) PacketReceived() {
	p.mu.Lock()
	p.received = time.Now()
	p.mu.Unlock()
}

func (p *pinger) PingResp() {
	p.mu.Lock()
	p.pending = false
	p.mu.Unlock()
}

func (*pinger) SetDebug(log.Logger) {}
