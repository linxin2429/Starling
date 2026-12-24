package pushclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
)

// Baseline 根据订阅读取指定类型的基线，转换成与推送相同的帧。
// 读取并发于更新合并，调用方应为北向请求设置超时。
type Baseline func(context.Context, *pushv1.Subscription, []pushv1.UpdateType) ([]*pushv1.ServerFrame, error)

// Client 表示一个页面上的连接。除 Login 外的选项在 Run 期间只读。
// OnFrame、OnStatus、OnBaseline、OnDisconnect 只在运行循环内调用，应尽快返回。
type Client struct {
	Endpoints     []string
	HTTP          *http.Client
	Clock         clock.Clock
	Login         *Login
	SSE           bool
	Subscriptions []*pushv1.Subscription
	Baseline      Baseline
	State         *State
	OnFrame       func(*pushv1.ServerFrame)
	OnStatus      func(*pushv1.SubscriptionStatus, []pushv1.UpdateType)
	OnBaseline    func(error)
	OnDisconnect  func(error)
}

// Run 从首次建立连接持续到调用者取消、登录会话失效或不能重试的错误。
// 断线后保留页面状态，每次重连都重新订阅并在确认后与最新基线合并。
func (c Client) Run(ctx context.Context) error {
	if len(c.Endpoints) == 0 || c.Login == nil || len(c.Subscriptions) == 0 {
		return errors.New("push: 缺少地址、登录会话或订阅")
	}
	if c.Clock == nil {
		c.Clock = clock.Real()
	}
	if c.State == nil {
		c.State = NewState()
	}
	ctx, cancel := context.WithCancel(ctx)
	var group sync.WaitGroup
	group.Go(func() {
		select {
		case <-ctx.Done():
		case <-c.Login.done:
			cancel()
		}
	})
	defer func() { cancel(); group.Wait() }()
	return c.reconnect(ctx)
}

func (c *Client) reconnect(ctx context.Context) error {
	var retry backoff
	var refreshAfter backoff
	for {
		t, err := c.Login.latest()
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		attempt := newAttempt(c, t, &refreshAfter)
		err = attempt.run(ctx)
		if c.OnDisconnect != nil {
			c.OnDisconnect(err)
		}
		if ctx.Err() != nil {
			continue
		}
		if !attempt.connected.IsZero() && c.Clock.Since(attempt.connected) >= time.Minute {
			retry = 0
		}
		if err := attempt.restart(ctx, err, &retry); err != nil {
			return err
		}
	}
}

type backoff time.Duration

func (b *backoff) next() time.Duration {
	d := max(time.Second, time.Duration(*b))
	*b = backoff(min(30*time.Second, d*2))
	return min(30*time.Second, d+jitter(d/2))
}

func jitter(d time.Duration) time.Duration {
	return rand.N(d) //nolint:gosec // G404：非安全用途的重试抖动。
}

func (a *attempt) restart(ctx context.Context, err error, retry *backoff) error {
	if errors.Is(err, errRotated) {
		return nil
	}
	f, ok := errors.AsType[*Failure](err)
	if !ok {
		f = &Failure{}
		if ce, yes := errors.AsType[websocket.CloseError](err); yes {
			switch int(ce.Code) {
			case 4401:
				f.Code = 401
			case 1003, 1007, 1009:
				return err
			}
			f.Reason = ce.Reason
		}
	}
	switch {
	case f.terminal():
		a.Login.stop(f)
		return f
	case f.Code == 401:
		if err := a.rotate(ctx); err != nil && !errors.Is(err, errRotated) {
			return err
		}
		return nil
	case f.Code != 0 && !f.retryable() && f.Reason != "PUSH_SESSION_MISMATCH":
		return err
	}
	return a.wait(ctx, max(f.RetryAfter, retry.next()))
}

func (a *attempt) wait(ctx context.Context, d time.Duration) error {
	select {
	case <-a.Clock.After(d):
		return nil
	case <-ctx.Done():
		if _, err := a.Login.latest(); err != nil {
			return err
		}
		return ctx.Err()
	}
}

func (f *Failure) terminal() bool {
	return f.Reason == "SESSION_REVOKED" || f.Reason == "TENANT_DISABLED"
}

func (f *Failure) retryable() bool {
	switch f.Code {
	case 429, 503, 504:
		return true
	default:
		return f.Reason == "CONFLICT"
	}
}

var errRotated = errors.New("push: SSE 令牌已更换")

func (a *attempt) rotate(ctx context.Context) error {
	latest, err := a.Login.latest()
	if err != nil {
		return err
	}
	if latest.generation == a.sent.generation && *a.refreshAfter != 0 {
		if err := a.wait(ctx, a.refreshAfter.next()); err != nil {
			return err
		}
	}
	t, err := a.Login.renew(ctx, a.sent)
	if err != nil {
		return err
	}
	if *a.refreshAfter == 0 {
		*a.refreshAfter = backoff(time.Second)
	}
	a.sent = t
	if a.SSE {
		return errRotated
	}
	return nil
}

type connection struct {
	socket *Socket
	read   func() (*pushv1.ServerFrame, error)
	close  io.Closer
}

func (a *attempt) open(ctx context.Context) (*connection, error) {
	start := rand.IntN(len(a.Endpoints)) //nolint:gosec // G404：仅用于负载均衡。
	var last error
	for j := range a.Endpoints {
		target := a.Endpoints[(j+start)%len(a.Endpoints)]
		link, err := a.dial(ctx, target)
		if err == nil {
			return link, nil
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			return nil, err
		}
		last = err
	}
	return nil, fmt.Errorf("push: 所有副本均拒绝连接: %w", last)
}

func (a *attempt) dial(ctx context.Context, target string) (*connection, error) {
	if a.SSE {
		stream, err := OpenStream(ctx, target, a.HTTP, a.sent.access, a.Subscriptions...)
		if err != nil {
			return nil, err
		}
		return &connection{close: stream, read: stream.Read}, nil
	}
	dialCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	ws, err := Dial(dialCtx, target, a.HTTP)
	if err != nil {
		return nil, err
	}
	return &connection{socket: ws, close: ws, read: func() (*pushv1.ServerFrame, error) { return ws.Read(ctx) }}, nil
}

func (a *attempt) run(ctx context.Context) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	var group sync.WaitGroup
	defer func() { cancel(); group.Wait() }()
	start := a.Clock.Now()
	opening := a.Clock.NewTimer(20 * time.Second)
	opened := make(chan struct{})
	group.Go(func() {
		select {
		case <-ctx.Done():
		case <-opened:
		case <-opening.C():
			cancel()
		}
	})
	link, err := a.open(ctx)
	close(opened)
	opening.Stop()
	if err != nil {
		return err
	}
	defer func() {
		cancel()
		if closeErr := link.close.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}()
	a.connected = a.Clock.Now()
	a.socket = link.socket
	if a.SSE {
		a.pending["auth"] = request{sent: start}
		for _, sub := range a.Subscriptions {
			a.pending["s-"+sub.GetSubscriptionId()] = request{sent: start, sub: sub}
		}
	} else if err := a.authenticate(ctx); err != nil {
		return err
	}
	events := make(chan event)
	group.Go(func() { readEvents(ctx, link, events) })
	if a.Baseline != nil {
		group.Go(func() { a.readBaselines(ctx) })
	}
	return a.loop(ctx, events)
}

type event struct {
	frame *pushv1.ServerFrame
	err   error
}

func readEvents(ctx context.Context, link *connection, events chan<- event) {
	for {
		frame, err := link.read()
		select {
		case <-ctx.Done():
			return
		case events <- event{frame, err}:
		}
		if err != nil {
			return
		}
	}
}
