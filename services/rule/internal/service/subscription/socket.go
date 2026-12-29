package subscription

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

type socket struct {
	edge    *edge
	conn    *websocket.Conn
	auth    biz.Session
	send    chan packet
	pull    chan request
	pulling atomic.Bool
	stopped atomic.Bool
	// 以下计数与全副本发送上限共用 edge.mu，包括已经出队但写入尚未结束的帧。
	pending, frames int
}

func (s *socket) offer(frame *v1.ServerFrame, p biz.Permit, pull bool) websocket.StatusCode {
	body, err := protojson.Marshal(frame)
	if err != nil {
		return websocket.StatusInternalError
	}
	if len(body) > maxOutput {
		return websocket.StatusMessageTooBig
	}
	e := s.edge
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing || s.stopped.Load() {
		return websocket.StatusGoingAway
	}
	if s.frames >= maxFrames || s.pending+len(body) > maxQueued || e.pending+len(body) > maxTotal {
		return websocket.StatusTryAgainLater
	}
	s.frames++
	s.pending += len(body)
	e.pending += len(body)
	s.send <- packet{wire: body, permit: p, pull: pull, payload: len(frame.GetMessages().GetMessages()) != 0}
	return 0
}

func (s *socket) release(sent packet) {
	s.edge.mu.Lock()
	defer s.edge.mu.Unlock()
	s.frames--
	s.pending -= len(sent.wire)
	s.edge.pending -= len(sent.wire)
	clear(sent.wire)
}

func (s *socket) run(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	// 写关闭控制帧后再取消读协程。提前取消 websocket.Read 会导致 TCP 直接断开，客户端收不到关闭码。
	stop := make(chan websocket.StatusCode, 1)
	var workers errgroup.Group
	for _, loop := range []func(context.Context) websocket.StatusCode{
		s.readLoop, s.writeLoop, s.pullLoop, s.recheckLoop, s.pingLoop,
	} {
		workers.Go(func() error {
			status := loop(ctx)
			select {
			case stop <- status:
			default:
			}
			return nil
		})
	}
	timer := s.edge.api.Clock.NewTimer(max(0, s.auth.Expires.Sub(s.edge.api.Clock.Now())))
	defer timer.Stop()
	var status websocket.StatusCode
	select {
	case status = <-stop:
	case <-timer.C():
		status = websocket.StatusPolicyViolation
	case <-s.edge.drain:
		status = websocket.StatusGoingAway
	}
	s.stopped.Store(true)
	s.shutdown(status)
	cancel()
	if err := workers.Wait(); err != nil {
		s.edge.log.Warn("托管订阅会话收尾失败")
	}
	close(s.send)
	for item := range s.send {
		s.release(item)
	}
}

func (s *socket) readLoop(ctx context.Context) websocket.StatusCode {
	for !s.stopped.Load() {
		frame, status := s.read(ctx)
		if status != 0 {
			return status
		}
		if status = s.dispatch(ctx, frame); status != 0 {
			return status
		}
	}
	return websocket.StatusNormalClosure
}

func (s *socket) pullLoop(ctx context.Context) websocket.StatusCode {
	for {
		select {
		case <-ctx.Done():
			return websocket.StatusGoingAway
		case item := <-s.pull:
			result, p, err := s.edge.api.pull(ctx, item.cmd, item.pull, true)
			var status websocket.StatusCode
			if err != nil {
				status = s.reject(item.cmd.RequestID, err, true)
			} else {
				status = s.offer(&v1.ServerFrame{
					RequestId: item.cmd.RequestID,
					Response:  &v1.ServerFrame_Messages{Messages: result},
				}, p, true)
			}
			if status != 0 {
				return status
			}
		}
	}
}

func (s *socket) writeLoop(ctx context.Context) websocket.StatusCode {
	for {
		select {
		case <-ctx.Done():
			return websocket.StatusGoingAway
		case packet := <-s.send:
			result := s.write(ctx, packet)
			s.release(packet)
			if result != 0 {
				return result
			}
		}
	}
}

func (s *socket) write(ctx context.Context, item packet) websocket.StatusCode {
	check, cancel := context.WithTimeout(ctx, time.Second)
	current, err := s.edge.api.Domain.Renew(check, s.auth)
	valid := err == nil && (!item.payload || s.edge.api.Domain.CanSend(check, item.permit))
	cancel()
	if !valid || !s.edge.api.Domain.Writable(current) ||
		item.permit.Check != nil && !s.edge.api.Domain.Writable(item.permit) {
		return websocket.StatusPolicyViolation
	}
	if s.stopped.Load() || !s.edge.api.Clock.Now().Before(s.auth.Expires) {
		return websocket.StatusGoingAway
	}
	if item.pull {
		// 客户端读到响应就可以再次拉取，可能早于 Write 返回。写完再归还会把这次拉取误判为重复。
		s.pulling.Store(false)
	}
	write, done := context.WithTimeout(ctx, 5*time.Second)
	defer done()
	if err := s.conn.Write(write, websocket.MessageText, item.wire); err != nil {
		return websocket.StatusGoingAway
	}
	return 0
}

func (s *socket) recheckLoop(ctx context.Context) websocket.StatusCode {
	ticker := s.edge.api.Clock.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return websocket.StatusGoingAway
		case <-ticker.C():
			check, cancel := context.WithTimeout(ctx, time.Second)
			_, err := s.edge.api.Domain.Renew(check, s.auth)
			cancel()
			if err != nil {
				return websocket.StatusPolicyViolation
			}
		}
	}
}

func (s *socket) pingLoop(ctx context.Context) websocket.StatusCode {
	ticker := s.edge.api.Clock.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return websocket.StatusGoingAway
		case <-ticker.C():
			ping, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := s.conn.Ping(ping)
			cancel()
			if err != nil {
				return websocket.StatusGoingAway
			}
		}
	}
}
