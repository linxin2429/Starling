package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

// Begin 在新一轮 Run 安装取消回调前重置收尾状态。任何后续握手均不得撤销同一轮的 Drain。
func (q *Queue) Begin() {
	q.mu.Lock()
	q.draining = false
	q.mu.Unlock()
}

// Attach 在 CONNACK 与 SUBACK 都成功后启用写入。旧连接的应答无法跨节点到达。
func (q *Queue) Attach(c transport.Conn) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.conn = c
	q.isolate.reset()
	l := c.Limits()
	q.maxPacket = l.PacketSize
	q.maxPending = min(l.Inflight, q.cfg.Burst, q.cfg.MaxInflight)
	now := time.Now()
	for _, e := range q.items {
		if e.stage == waiting {
			e.ready = now.Add(q.cfg.ReplyTimeout)
		}
	}
}

// Drain 停止新的上报写出，继续接收应答。
func (q *Queue) Drain() {
	q.mu.Lock()
	q.draining = true
	q.mu.Unlock()
	q.notify()
}

// InterruptWrite 在收尾时限到达时解除阻塞的同步写入。正常情况下由 Run 优雅地发送 DISCONNECT。
func (q *Queue) InterruptWrite() {
	q.mu.Lock()
	c := q.conn
	q.conn = nil
	q.mu.Unlock()
	if c != nil && q.writing.Load() {
		c.Abort(context.Canceled)
	}
}

// Detach 在关闭连接后等待旧确认处理结束，避免其修改下一轮的状态。
func (q *Queue) Detach(interrupted bool) {
	q.mu.Lock()
	q.conn = nil
	q.mu.Unlock()
	q.acks.Wait()
	if !interrupted || !q.cfg.Legacy {
		return
	}
	q.mu.Lock()
	var notify func()
	if e := q.isolate.lost(); e != nil {
		notify = q.finish(e, &events.RejectedError{})
	}
	q.mu.Unlock()
	if notify != nil {
		notify()
	}
}

// Pump 在 Run 所在协程执行。收尾期间只写出下行应答，已入队的上报留到下一次 Run。
func (q *Queue) Pump(ctx context.Context, c transport.Conn, drain bool) {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for ctx.Err() == nil {
		select {
		case <-c.Done():
			return
		default:
		}
		e, wakeAt, notify, idle := q.next(time.Now())
		if notify != nil {
			notify()
			continue
		}
		if e != nil {
			q.publish(ctx, c, e)
			continue
		}
		if drain && idle {
			return
		}
		var tick <-chan time.Time
		if !wakeAt.IsZero() {
			d := time.Until(wakeAt)
			if timer == nil {
				timer = time.NewTimer(d)
			} else {
				timer.Reset(d)
			}
			tick = timer.C
		}
		select {
		case <-ctx.Done():
			return
		case <-c.Done():
			return
		case <-q.wake:
		case <-tick:
		}
	}
}

func first(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

func (q *Queue) next(now time.Time) (*entry, time.Time, func(), bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	idle := q.flight == 0 && q.slots == 0
	if q.conn == nil {
		return nil, time.Time{}, nil, idle
	}
	e, at, notify := q.pick(now)
	if notify != nil || e == nil {
		return nil, at, notify, idle
	}
	if q.flight >= q.maxPending || (q.isolate.single && q.flight > 0) {
		return nil, at, nil, idle
	}
	if e.size > q.maxPacket {
		return nil, at, q.finish(e, events.ErrPayloadTooLarge), false
	}
	if now.Before(q.pauseUntil) {
		return nil, first(at, q.pauseUntil), nil, idle
	}
	if d := q.take(now, e.size); d > 0 {
		return nil, first(at, now.Add(d)), nil, idle
	}
	e.stage = sent
	e.started = now
	e.receipt.Attempts++
	e.receipt.Reply = nil
	e.generation = q.generation
	q.flight++
	q.writing.Store(true)
	if q.cfg.Legacy {
		q.isolate.last = e
		q.isolate.written = true
	}
	if e.WaitReply && q.cfg.Hooks.UplinkFault != nil {
		if q.last == nil {
			q.last = make(map[string]lastSent)
		}
		q.last[e.Method] = lastSent{e.ID, now}
	}
	return e, time.Time{}, nil, false
}

// pick 在同优先级内保持原始队列的到达次序。退避条目不阻塞后续上报。
func (q *Queue) pick(now time.Time) (*entry, time.Time, func()) {
	var normal, suspect *entry
	var wakeAt time.Time
	for _, e := range q.items {
		if e.stage == sent || (q.draining && !e.response) {
			continue
		}
		if e.stage == waiting && !now.Before(e.ready) {
			if done := q.replyTimeout(now, e); done != nil {
				return nil, time.Time{}, done
			}
		}
		if now.Before(e.ready) {
			wakeAt = first(wakeAt, e.ready)
			continue
		}
		normal, suspect = prefer(e, normal, suspect)
	}
	if normal == nil || (suspect != nil && q.isolate.confirmed) {
		return suspect, wakeAt, nil
	}
	return normal, wakeAt, nil
}

func prefer(e, normal, suspect *entry) (*entry, *entry) {
	if e.suspect {
		if suspect == nil {
			suspect = e
		}
	} else if normal == nil || (e.response && !normal.response) {
		normal = e
	}
	return normal, suspect
}

func (q *Queue) publish(ctx context.Context, c transport.Conn, e *entry) {
	if h := q.cfg.Hooks.UplinkSending; h != nil && !e.response {
		h(e.ID, e.started)
	}
	// 写出和等待确认合用总时限，脱离调用方的 ctx，取消一条消息不能终止同连接上的其他消息。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), q.cfg.PubackTimeout)
	wait, err := c.Publish(ctx, e.Topic, e.Payload, 1)
	q.writing.Store(false)
	if err != nil {
		cancel()
		q.confirm(c, e, 0, err)
		return
	}
	q.acks.Go(func() {
		defer cancel()
		code, err := wait(ctx)
		q.confirm(c, e, code, err)
	})
}

func (q *Queue) confirm(c transport.Conn, e *entry, code byte, err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		err = transport.ErrAck
	}
	q.mu.Lock()
	if err != nil {
		// Paho 会在清理所有会话状态后才关闭 Done，期间不能继续向坏连接写入。
		q.conn = nil
	}
	q.flight--
	attempt := events.UplinkAttempt{
		SentAt: e.started, RetryCause: e.retryCause,
		Method: e.Method, ID: e.ID, Topic: e.Topic, Attempt: e.receipt.Attempts,
		Bytes: e.size, Code: code, Duration: time.Since(e.started), Err: err,
	}
	notify := q.ack(e, code, err)
	q.mu.Unlock()
	if err != nil {
		c.Abort(err)
	}
	q.notify()
	if h := q.cfg.Hooks.UplinkAttempt; h != nil {
		h(attempt)
	}
	if notify != nil {
		notify()
	}
}

func (q *Queue) ack(e *entry, code byte, err error) func() {
	if e.stage == complete {
		return nil
	}
	early := e.early
	e.early = nil
	if err != nil {
		e.stage = queued
		e.retryCause = "disconnect"
		return nil
	}
	switch code {
	case 0, 0x10:
		if q.cfg.Legacy {
			q.isolate.ack(e, q.items)
		}
		if e.generation == q.generation {
			q.pauses = 0
		}
		e.receipt.Committed = true
		if !e.WaitReply {
			return q.finish(e, nil)
		}
		if early != nil {
			return q.applicationReply(e, early)
		}
		e.stage = waiting
		e.ready = time.Now().Add(q.cfg.ReplyTimeout)
		return nil
	case 0x87, 0x90, 0x99:
		return q.finish(e, &events.RejectedError{Code: code})
	default:
		return q.pause(e, code)
	}
}

// QoS0 只允许在线时立即写出，不进入待发队列。
func (q *Queue) QoS0(ctx context.Context, m Message) (*events.Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n := transport.PacketBytes(m.Topic, len(m.Payload), q.cfg.Legacy, true)
	start := time.Now()
	c, err := q.reserveImmediate(start, n)
	if err != nil {
		return nil, err
	}
	if h := q.cfg.Hooks.UplinkSending; h != nil {
		h(m.ID, start)
	}
	_, err = c.Publish(ctx, m.Topic, m.Payload, 0)
	receipt := &events.Receipt{ID: m.ID, Attempts: 1}
	if h := q.cfg.Hooks.UplinkAttempt; h != nil {
		h(events.UplinkAttempt{
			SentAt: start,
			Method: m.Method, ID: m.ID, Topic: m.Topic,
			Attempt: 1, Bytes: n, Duration: time.Since(start), Err: err,
		})
	}
	if h := q.cfg.Hooks.UplinkDone; h != nil {
		h(events.UplinkResult{Method: m.Method, ID: m.ID, Topic: m.Topic, Receipt: receipt, Err: err})
	}
	return receipt, err
}

func (q *Queue) reserveImmediate(now time.Time, size int) (transport.Conn, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	switch {
	case size > q.maxPacket:
		return nil, events.ErrPayloadTooLarge
	case q.conn == nil || q.draining:
		return nil, events.ErrNotConnected
	case now.Before(q.pauseUntil) || q.take(now, size) > 0:
		return nil, events.ErrSendRateLimited
	default:
		return q.conn, nil
	}
}
