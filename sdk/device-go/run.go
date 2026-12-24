package device

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/linxin2429/Starling/sdk/device-go/internal/inbound"
	"github.com/linxin2429/Starling/sdk/device-go/internal/session"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

// Run 维持连接直至 ctx 被取消或其他设备接管。停止后可再次运行，未完成的上报和去重记录保留。
// 取消后等待处理函数退出，返回 ctx.Err()。同一时刻只允许一个 Run。
func (c *Client) Run(ctx context.Context) error {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return ErrRunning
	}
	c.running = true
	c.mu.Unlock()
	defer c.transition(StateStopped)
	handlers, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := c.newRun(cancel)
	stop := context.AfterFunc(ctx, r.beginDrain)
	defer r.finish(handlers, stop)
	receive := func(name string, b []byte) { r.router.Receive(handlers, name, b) }
	for ctx.Err() == nil {
		r.connect(ctx, receive)
		// 握手配置和退避判定的栈帧不随每个空闲设备常驻。
		if r.d.Online {
			c.out.Pump(ctx, r.conn, false)
		}
		if err := r.advance(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// run 的生命周期与单次 Run 一致。不同连接复用下行路由，取消时只启动一次收尾计时。
type run struct {
	client *Client
	router inbound.Router
	cancel context.CancelFunc
	once   sync.Once
	timer  *time.Timer
	conn   transport.Conn
	d      Disconnect
	since  time.Time
	local  bool
}

func (c *Client) newRun(cancel context.CancelFunc) *run {
	c.out.Begin()
	return &run{client: c, cancel: cancel, router: inbound.Router{Config: inbound.Config{
		ProductKey: c.cfg.ProductKey, DeviceName: c.cfg.DeviceName,
		Queue: c.cfg.DownlinkQueue, Concurrency: c.cfg.ServiceConcurrency, Timeout: c.cfg.HandlerTimeout,
		Model: c.cfg.ThingModel, Store: c.o.store, Out: c.out,
		Logger: c.o.logger, Hooks: &c.o.hooks, Handlers: &c.handlers,
	}}}
}

func (r *run) beginDrain() {
	r.once.Do(func() {
		r.router.Stop()
		r.client.out.Drain()
		expire := func() {
			r.client.out.InterruptWrite()
			r.cancel()
		}
		if r.client.cfg.DrainTimeout == 0 {
			expire()
			return
		}
		r.timer = time.AfterFunc(r.client.cfg.DrainTimeout, expire)
	})
}

func (r *run) finish(ctx context.Context, stop func() bool) {
	stop()
	r.beginDrain()
	r.client.drain(ctx, &r.router, r.conn, r.conn != nil && r.d.Online)
	if r.local {
		r.client.disconnected(r.d, false)
	}
	if r.timer != nil && !r.timer.Stop() {
		<-ctx.Done()
	}
	r.cancel()
}

func (r *run) advance(ctx context.Context) error {
	c := r.client
	if ctx.Err() != nil {
		r.local = true
		r.d.By, r.d.Err = "local", ctx.Err()
		return ctx.Err()
	}
	if r.conn != nil {
		c.close(r.conn, r.d.Online, &r.d)
		r.conn = nil
	}
	alert := c.policy.Decide(&r.d, r.since)
	if r.d.Class == "stop" {
		c.disconnected(r.d, alert)
		return ErrSessionTakenOver
	}
	c.index = (c.index + 1) % len(c.cfg.Endpoints)
	c.transition(StateBackoff)
	c.disconnected(r.d, alert)
	select {
	case <-ctx.Done():
	case <-c.updated:
	case <-time.After(r.d.RetryIn):
	}
	return nil
}

func (c *Client) disconnected(d Disconnect, alert bool) {
	if h := c.o.hooks.Disconnected; h != nil {
		h(d)
	}
	if h := c.o.hooks.Alert; alert && h != nil {
		h(Alert{Class: d.Class, Code: d.Code, Err: d.Err})
	}
}

func (r *run) connect(ctx context.Context, receive func(string, []byte)) {
	c := r.client
	c.transition(StateConnecting)
	r.d = Disconnect{By: "network"}
	r.since = time.Time{}
	cfg, err := c.connectConfig(receive)
	if err != nil {
		r.d.Err = err
		return
	}
	conn, abandoned, err := transport.Open(ctx, cfg)
	if abandoned {
		c.policy.Abandon()
	}
	if err != nil {
		r.d.Err = err
		return
	}
	r.conn = conn
	r.d.AcceptedAt = time.Now()
	c.transition(StateSubscribing)
	if err := c.subscribe(ctx, conn); err != nil {
		r.d.Err = err
		return
	}
	r.since = time.Now()
	r.d.Online = true
	c.out.Attach(conn)
	c.transition(StateOnline)
	if h := c.o.hooks.Connected; h != nil {
		h(cfg.Endpoint, conn.Limits().KeepAlive, r.d.AcceptedAt)
	}
}

func (c *Client) subscribe(ctx context.Context, conn transport.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.SubscribeTimeout)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { conn.Abort(ctx.Err()) })
	defer stop()
	filters := c.filters()
	codes, err := conn.Subscribe(ctx, filters)
	if err != nil {
		return err
	}
	for i, code := range codes {
		if code < 0x80 {
			continue
		}
		if i == 0 {
			return session.ErrSubscription
		}
		if h := c.o.hooks.SubscriptionRejected; h != nil {
			h(filters[i], code)
		}
	}
	return nil
}

func (c *Client) close(conn transport.Conn, online bool, d *Disconnect) {
	err := conn.Close(false)
	cause := conn.Cause()
	if d.Err == nil || cause.By == "server" {
		d.By, d.Code, d.Err = cause.By, cause.Code, cause.Err
	}
	if err != nil {
		d.Err = errors.Join(d.Err, err)
	}
	if online {
		c.out.Detach(true)
	}
}

func (c *Client) drain(ctx context.Context, r *inbound.Router, conn transport.Conn, online bool) {
	c.transition(StateDraining)
	if online {
		c.out.Pump(ctx, conn, true)
	}
	if conn != nil {
		if err := conn.Close(online); err != nil && c.o.logger != nil {
			c.o.logger.WarnContext(ctx, "MQTT 连接收尾失败")
		}
	}
	if online {
		c.out.Detach(false)
	}
	r.Wait()
}
