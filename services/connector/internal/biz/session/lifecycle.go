package session

import (
	"context"
	"strings"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Connected 在真正写出 CONNACK 后生成上线事件，随后复核登记，以覆盖接管指令在握手中丢失的情形。
func (l *link) Connected() {
	ctx := context.Background()
	h := l.hub
	l.mu.Lock()
	if l.state == finished {
		l.mu.Unlock()
		return
	}
	if l.state == registered {
		l.state = online
		h.due.set(l, h.firstReviewAt(l.session))
	}
	s := l.session
	event := biz.NewEnvelope(s, biz.ConnectEvent, h.Clock.Now())
	l.events.Connected(ctx, event, func() { l.close(ctx, biz.UplinkFailed) })
	l.probeDone()
	detail := ""
	if l.ignoredRetain {
		detail = "will_retain_ignored"
	}
	h.Traces.Connection(ctx, event, detail, 0)
	reason := l.reason
	l.mu.Unlock()
	if reason != "" {
		l.sendClose(ctx, reason)
		return
	}
	if err := h.reconcile(ctx, s); err != nil {
		h.Log.Failure(ctx, "post_connect", err)
	}
}

// mark 只改变状态，先隔离上下行。大量租户连接可以先一起标记，再分批关闭。
func (l *link) mark(reason biz.Reason) bool {
	l.down.Lock()
	defer l.down.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.markLocked(reason)
}

func (l *link) markLocked(reason biz.Reason) bool {
	if l.state >= closing || (l.state == draining && reason == biz.NodeDrain) {
		return false
	}
	shouldClose := l.state == online || l.state == draining
	l.interruptDrainLocked()
	l.state = closing
	if shouldClose && reason == biz.NodeDrain {
		l.state = draining
	}
	l.reason = reason
	l.closeTime = l.hub.Clock.Now()
	return shouldClose
}

func (l *link) close(ctx context.Context, reason biz.Reason) {
	if l.mark(reason) {
		l.sendClose(ctx, reason)
	}
}

func (l *link) sendClose(ctx context.Context, reason biz.Reason) {
	l.hub.Tasks.Go(func() {
		if reason == biz.NodeDrain && !l.waitForAcks(ctx) {
			return
		}
		l.wire.Disconnect(reason)
	})
}

// waitForAcks 只在摘流仍负责断开时返回 true。等待中若发生接管、吊销或对端断开，
// 由新的关闭路径负责收尾，防止摘流抢发 DISCONNECT 或阻塞后台任务退出。
func (l *link) waitForAcks(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.hub.opts.CommitTimeout)
	defer cancel()
	l.mu.Lock()
	if l.state != draining {
		// 若摘流命中尚未写出 CONNACK 的已登记会话，握手结束后没有上行需要等待。
		send := l.state == closing && l.reason == biz.NodeDrain
		l.mu.Unlock()
		return send
	}
	l.cancelDrain = cancel
	l.mu.Unlock()
	err := l.stream.Drain(ctx)
	l.mu.Lock()
	if l.state != draining {
		l.mu.Unlock()
		return false
	}
	l.cancelDrain = nil
	l.state = closing
	l.mu.Unlock()
	if err != nil {
		l.hub.Log.Failure(ctx, "uplink_drain", err)
	}
	return true
}

func (l *link) interruptDrainLocked() {
	if l.cancelDrain != nil {
		l.cancelDrain()
		l.cancelDrain = nil
	}
}

// Closed 对同一连接只执行一次。没有写出 CONNACK 的已登记连接同样要等待离线确认。
func (l *link) Closed(reason biz.Reason, publishWill bool, code byte) {
	l.end(context.Background(), reason, publishWill, code)
}

func (l *link) end(ctx context.Context, reason biz.Reason, publishWill bool, code byte) {
	h := l.hub
	l.down.Lock()
	defer l.down.Unlock()
	l.mu.Lock()
	if l.state == finished || l.events == nil {
		l.mu.Unlock()
		return
	}
	if l.reason != "" {
		reason = l.reason
		publishWill = reason == biz.ConnectionLost || reason == biz.ProtocolError || reason == biz.KeepaliveTimeout
	} else {
		l.reason = reason
		l.closeTime = h.Clock.Now()
	}
	l.interruptDrainLocked()
	l.state = finished
	h.due.remove(l)
	l.probeDone()
	s := l.session
	authenticated, closed := l.authenticated, l.closeTime
	event := biz.NewEnvelope(s, biz.DisconnectEvent, closed)
	event.Reason = reason
	h.table.remove(l, &s)
	l.mu.Unlock()
	if h.Security != nil {
		h.Security.Close(s.TenantID, authenticated, closed, reason)
	}
	h.Metrics.Disconnects.WithLabelValues(string(reason)).Inc()
	h.Traces.Connection(ctx, event, "", code)
	enqueue := func() {
		l.releaseWill()
		l.events.Disconnected(ctx, event, h.release(s))
		h.finished()
	}
	if !publishWill || l.will == nil {
		enqueue()
		return
	}
	if !h.Tasks.Go(func() {
		l.publishWill(context.WithoutCancel(ctx), event)
		enqueue()
	}) {
		h.Uplink.Record(l.will.QoS, biz.Unavailable)
		enqueue()
	}
}

func (l *link) publishWill(ctx context.Context, disconnect *biz.Envelope) {
	m := *l.will
	if combine(m.Topic) {
		l.hub.Uplink.Record(m.QoS, biz.Unsupported)
		return
	}
	if m.Properties == nil {
		m.Properties = make(map[string]string)
	}
	m.Properties["mqtt.will"] = "1"
	m.Received = disconnect.Message.Received
	e := biz.NewEnvelope(disconnect.Session, biz.PublishEvent, m.Received)
	e.Message = m
	l.hub.Uplink.Commit(ctx, e)
}

func combine(name string) bool {
	return strings.HasPrefix(name, "/ext/session/") && strings.Contains(name, "/combine/")
}

func (h *Hub) release(s biz.Session) func(context.Context) error {
	return func(ctx context.Context) error {
		unlock := h.table.lock(s.Key)
		defer unlock()
		if h.reaped.Load() {
			// 已被回收的进程仍提交最后一条离线事件，条目与索引留给回收者。
			return nil
		}
		return h.Registry.Release(ctx, s)
	}
}
