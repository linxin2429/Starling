package pushclient

import (
	"context"
	"errors"
	"strconv"
	"time"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
)

type request struct {
	sent time.Time
	sub  *pushv1.Subscription
}

type attempt struct {
	*Client
	sent                                      token
	socket                                    *Socket
	refreshAfter                              *backoff
	connected, last, renewAt, recheck, lossAt time.Time
	retryAuthAt                               time.Time
	lossTypes                                 []pushv1.UpdateType
	sequence                                  int
	registered                                bool
	pending                                   map[string]request
	subscriptions                             map[string]*pushv1.Subscription
	acknowledged                              map[string]*pushv1.SubscriptionStatus
	unavailable                               map[string]int
	retries                                   map[string]time.Time

	queued map[string]baselineJob
	jobs   chan baselineJob
	done   chan baselineResult
}

func newAttempt(c *Client, t token, b *backoff) *attempt {
	a := &attempt{
		Client: c, sent: t, refreshAfter: b,
		pending: make(map[string]request), subscriptions: make(map[string]*pushv1.Subscription),
		acknowledged: make(map[string]*pushv1.SubscriptionStatus),
		unavailable:  make(map[string]int), retries: make(map[string]time.Time),
		queued: make(map[string]baselineJob), jobs: make(chan baselineJob), done: make(chan baselineResult),
	}
	for _, sub := range c.Subscriptions {
		a.subscriptions[sub.GetSubscriptionId()] = sub
	}
	return a
}

func (a *attempt) authenticate(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	a.renewAt = time.Time{}
	a.retryAuthAt = time.Time{}
	a.pending["auth"] = request{sent: a.Clock.Now()}
	return a.socket.Authenticate(ctx, "auth", a.sent.access)
}

func (a *attempt) subscribe(ctx context.Context, sub *pushv1.Subscription) error {
	a.sequence++
	id := "s" + strconv.Itoa(a.sequence)
	a.pending[id] = request{sent: a.Clock.Now(), sub: sub}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	return a.socket.Subscribe(ctx, id, sub)
}

func (a *attempt) loop(ctx context.Context, events <-chan event) error {
	a.last = a.connected
	a.recheck = a.last.Add(5 * time.Minute)
	timer := a.Clock.NewTimer(time.Minute)
	defer timer.Stop()
	for {
		timer.Reset(a.Clock.Until(a.nextDeadline()))
		jobs, job := a.nextJob()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C():
			if err := a.onTimer(ctx); err != nil {
				return err
			}
		case ev := <-events:
			if ev.err != nil {
				return ev.err
			}
			a.last = a.Clock.Now()
			if err := a.onFrame(ctx, ev.frame); err != nil {
				return err
			}
		case jobs <- job:
			delete(a.queued, job.sub.GetSubscriptionId())
		case result := <-a.done:
			for _, f := range result.frames {
				a.State.Merge(f)
			}
			if a.OnBaseline != nil {
				a.OnBaseline(result.err)
			}
		}
	}
}

func (a *attempt) nextDeadline() time.Time {
	d := a.last.Add(75 * time.Second)
	consider := func(t time.Time) {
		if !t.IsZero() && t.Before(d) {
			d = t
		}
	}
	consider(a.recheck)
	consider(a.renewAt)
	consider(a.retryAuthAt)
	consider(a.lossAt)
	for _, at := range a.retries {
		consider(at)
	}
	for _, r := range a.pending {
		base := r.sent
		if a.last.After(base) {
			base = a.last
		}
		consider(base.Add(20 * time.Second))
		consider(r.sent.Add(90 * time.Second))
	}
	return d
}

func (a *attempt) onTimer(ctx context.Context) error {
	now := a.Clock.Now()
	if now.Sub(a.last) >= 75*time.Second {
		return errors.New("push: 空闲超时")
	}
	for _, r := range a.pending {
		elapsed := now.Sub(r.sent)
		if elapsed >= 90*time.Second || elapsed >= 20*time.Second && now.Sub(a.last) >= 20*time.Second {
			return errors.New("push: 应答超时")
		}
	}
	if !a.renewAt.IsZero() && !now.Before(a.renewAt) {
		return a.reauthenticate(ctx)
	}
	if !a.retryAuthAt.IsZero() && !now.Before(a.retryAuthAt) {
		return a.authenticate(ctx)
	}
	a.reconcile(now)
	for id, at := range a.retries {
		if !now.Before(at) {
			delete(a.retries, id)
			if err := a.subscribe(ctx, a.subscriptions[id]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *attempt) onFrame(ctx context.Context, f *pushv1.ServerFrame) error {
	a.State.Merge(f)
	if a.OnFrame != nil {
		a.OnFrame(f)
	}
	reply := f.GetClientFrameId()
	r := a.pending[reply]
	delete(a.pending, reply)
	if err := FrameError(f); err != nil {
		failure, _ := errors.AsType[*Failure](err)
		return a.onFailure(ctx, r, failure)
	}
	switch v := f.GetFrame().(type) {
	case *pushv1.ServerFrame_Session:
		return a.onSession(ctx, reply, v.Session)
	case *pushv1.ServerFrame_Subscription:
		id := v.Subscription.GetSubscriptionId()
		sub := a.subscriptions[id]
		if sub == nil {
			break
		}
		delete(a.pending, "s-"+id)
		delete(a.unavailable, id)
		a.acknowledged[id] = v.Subscription
		if a.OnStatus != nil {
			a.OnStatus(v.Subscription, Unsupported(sub, v.Subscription))
		}
		a.enqueue(id, nil)
	case *pushv1.ServerFrame_DataLoss:
		if a.lossAt.IsZero() {
			a.lossAt = a.Clock.Now().Add(jitter(5 * time.Second))
		}
		a.lossTypes = union(a.lossTypes, v.DataLoss.GetTypes())
	}
	return nil
}

func (a *attempt) onSession(ctx context.Context, reply string, s *pushv1.SessionStatus) error {
	if a.SSE {
		delete(a.pending, "auth")
	}
	if s.GetState() == pushv1.SessionStatus_STATE_REAUTHENTICATION_REQUIRED {
		if _, busy := a.pending["auth"]; busy {
			return nil
		}
		return a.reauthenticate(ctx)
	}
	if a.SSE || reply == "auth" {
		*a.refreshAfter = 0
		if expiry := s.GetExpireTime(); expiry != nil {
			a.renewAt = expiry.AsTime().Add(-2 * time.Minute)
		}
	}
	if a.registered || a.SSE {
		return nil
	}
	a.registered = true
	for _, sub := range a.Subscriptions {
		if err := a.subscribe(ctx, sub); err != nil {
			return err
		}
	}
	return nil
}

func (a *attempt) reauthenticate(ctx context.Context) error {
	if err := a.rotate(ctx); err != nil {
		return err
	}
	return a.authenticate(ctx)
}

func (a *attempt) onFailure(ctx context.Context, r request, f *Failure) error {
	if f.terminal() {
		a.Login.stop(f)
		return f
	}
	if f.Closing || a.SSE || f.Reason == "PUSH_SESSION_MISMATCH" {
		return f
	}
	if f.Code == 401 {
		return a.reauthenticate(ctx)
	}
	if f.retryable() && r.sub != nil {
		id := r.sub.GetSubscriptionId()
		if f.Code == 503 {
			a.unavailable[id]++
			if a.unavailable[id] >= 3 {
				return f
			}
		}
		a.retries[id] = a.Clock.Now().Add(max(f.RetryAfter, time.Second))
		return nil
	}
	if f.retryable() && !r.sent.IsZero() {
		// 依赖超时或限流未否定本次令牌，不再次消耗登录会话的刷新额度。
		a.retryAuthAt = a.Clock.Now().Add(max(f.RetryAfter, time.Second))
		return nil
	}
	return f
}

func (a *attempt) reconcile(now time.Time) {
	if !now.Before(a.recheck) {
		a.recheck = now.Add(5 * time.Minute)
		for id := range a.acknowledged {
			a.enqueue(id, nil)
		}
	}
	if !a.lossAt.IsZero() && !now.Before(a.lossAt) {
		for id := range a.acknowledged {
			a.enqueue(id, a.lossTypes)
		}
		a.lossAt = time.Time{}
		a.lossTypes = nil
	}
}
