package outbox

import (
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
)

// Reply 按 method 和 ID 配对。接收循环可能先于 PUBACK 等待者得到调度，此时先保存应答。
func (q *Queue) Reply(method string, r alink.Reply) bool {
	q.mu.Lock()
	if r.ID == "" {
		last := q.last[method]
		q.mu.Unlock()
		if h := q.cfg.Hooks.UplinkFault; h != nil {
			h(events.UplinkFault{Method: method, Code: int(r.Code), Msg: r.Msg, LastID: last.id, LastSent: last.at})
		}
		return true
	}
	for _, e := range q.items {
		if !e.WaitReply || e.Method != method || e.ID != r.ID || e.receipt.Attempts == 0 {
			continue
		}
		var notify func()
		switch {
		case e.stage == sent:
			if e.early == nil {
				e.early = &r
			}
		case e.stage == waiting || (e.receipt.Committed && r.Code == alink.CodeOK):
			notify = q.applicationReply(e, &r)
		default:
		}
		q.mu.Unlock()
		q.notify()
		if notify != nil {
			notify()
		}
		return true
	}
	q.mu.Unlock()
	return false
}

func (q *Queue) applicationReply(e *entry, r *alink.Reply) func() {
	e.receipt.Reply = r
	code := int(r.Code)
	if code == 200 {
		return q.finish(e, nil)
	}
	if e.retries < 3 && (code == 429 || (code >= 500 && code <= 599 && code != 501)) {
		e.stage = queued
		e.retryCause = "reply_error"
		e.ready = time.Now().Add(q.backoff(e.retries))
		e.retries++
		return nil
	}
	return q.finish(e, &events.ReplyError{Code: code, Msg: r.Msg, Data: r.Data})
}

func (q *Queue) replyTimeout(now time.Time, e *entry) func() {
	if e.retries >= 3 {
		return q.finish(e, events.ErrReplyTimeout)
	}
	e.stage = queued
	e.retryCause = "reply_timeout"
	delay := time.Second << (e.retries + 1)
	e.ready = now.Add(delay + time.Duration(float64(delay)*q.jitter()/2))
	e.retries++
	return nil
}

func (q *Queue) backoff(n int) time.Duration {
	high := min(120*time.Second, time.Second<<min(n, 7))
	return time.Duration(q.jitter() * float64(high))
}

func (q *Queue) pause(e *entry, code byte) func() {
	e.stage = queued
	e.retryCause = "nack"
	// 在本次暂停前已经写出的报文只共同触发一次暂停，较晚的 0x97 仍应落实 30 秒的下限。
	now := time.Now()
	if e.generation != q.generation {
		if code == 0x97 && q.pauseUntil.Before(now.Add(30*time.Second)) {
			q.pauseUntil = now.Add(30 * time.Second)
		}
		return nil
	}
	d := q.backoff(q.pauses)
	if code == 0x97 {
		d += 30 * time.Second
	}
	q.generation++
	q.pauses++
	q.pauseUntil = now.Add(d)
	if h := q.cfg.Hooks.UplinkPaused; h != nil {
		return func() { h(code, d) }
	}
	return nil
}
