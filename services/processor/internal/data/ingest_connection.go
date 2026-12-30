package data

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/linxin2429/Starling/pkg/mq"
)

// connectionIdentity 在重新核对两端前保持拉取门关闭。校验与连接事件之间只能
// 交换版本，不能把网络调用放在连接事件回调持有的锁内。
type connectionIdentity struct {
	checkMu    sync.Mutex
	started    atomic.Uint64
	blocked    bool
	mu         sync.Mutex
	version    uint64
	changed    error
	conn       [2]*mq.Conn
	reconnects [2]atomic.Uint64
	detach     func()
}

func (i *Ingest) watchSources(tech *mq.Conn, opts IngestOptions) {
	i.identity.conn = [2]*mq.Conn{opts.Business, tech}
	i.checkSources = func(ctx context.Context) error {
		if err := opts.Verify(ctx, opts.Business.JetStream()); err != nil {
			return fmt.Errorf("processor: 核对业务连接: %w", err)
		}
		if err := opts.Verify(ctx, tech.JetStream()); err != nil {
			return fmt.Errorf("processor: 核对技术连接: %w", err)
		}
		return nil
	}
	businessCancel, techCancel := opts.Business.Watch(i.connectionEvent), tech.Watch(i.connectionEvent)
	i.identity.detach = sync.OnceFunc(func() {
		businessCancel()
		techCancel()
	})
}

func (i *Ingest) connectionEvent(event mq.ConnEvent) {
	if event.Kind != mq.ConnDisconnected && event.Kind != mq.ConnReconnected {
		return
	}
	i.identity.mu.Lock()
	defer i.identity.mu.Unlock()
	i.identity.version++
	i.setUnavailable(true)
}

func (i *Ingest) setUnavailable(stopped bool) {
	i.invalidSource.Store(stopped)
	for _, g := range i.budget.gates {
		g.Set("ingest_identity", stopped)
	}
}

// unavailable 也检查连接自身计数，封住网络已经切换、事件回调尚未执行的间隙。
func (i *Ingest) unavailable() bool {
	if i.invalidSource.Load() {
		return true
	}
	// Stats 需要连接写锁。只接受在本次调用开始之后才发起的检查，
	// 不能复用排队之前已在途的旧检查或按时间缓存结果。
	s := &i.identity
	seen := s.started.Load()
	s.checkMu.Lock()
	defer s.checkMu.Unlock()
	if seen == s.started.Load() {
		s.started.Add(1)
		s.blocked = s.disconnected()
	}
	return s.blocked || i.invalidSource.Load()
}

func (s *connectionIdentity) disconnected() bool {
	for n, conn := range s.conn {
		if conn == nil {
			continue
		}
		if !conn.NATS().IsConnected() || conn.NATS().Stats().Reconnects != s.reconnects[n].Load() {
			return true
		}
	}
	return false
}

func (s *connectionIdentity) snapshot() [2]uint64 {
	var current [2]uint64
	for n, conn := range s.conn {
		if conn != nil {
			current[n] = conn.NATS().Stats().Reconnects
		}
	}
	return current
}

func (i *Ingest) verifySources(ctx context.Context) error {
	s := &i.identity
	s.mu.Lock()
	version, changed := s.version, s.changed
	s.mu.Unlock()
	if changed != nil {
		return changed
	}
	before := s.snapshot()
	err := i.checkSources(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case errors.Is(err, errIdentityChanged):
		// 已证实的物理替换必须重新启动并重新核对激活清单。
		s.changed = err
	case s.changed != nil:
		err = s.changed
	case err == nil && (s.version != version || before != s.snapshot()):
		err = mq.ErrStreamMismatch
	case err == nil:
		for n := range before {
			s.reconnects[n].Store(before[n])
		}
	}
	i.setUnavailable(err != nil)
	return err
}
