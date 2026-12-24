package biz

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"golang.org/x/sync/errgroup"
)

// Hub 管理一个副本的连接、租户与副本级资源。锁顺序为 Hub → tenant → Session，
// 记录和通知队列的锁只在此顺序之后获取，绝不持锁等待远程操作。
type Hub struct {
	opts Options
	deps Dependencies

	mu                sync.Mutex
	sessions          map[*Session]struct{}
	tenants           map[uuid.UUID]*tenant
	running, stopping bool
	downSince         time.Time
	drained           chan struct{}
	ready             chan struct{}
	start             chan *tenant
	writers           sync.WaitGroup

	pending, devices, queued atomic.Int64
	resolveSlots, checkSlots chan struct{}
	records                  *revocations
	notices                  [noticeKinds]*notices
}

// NewHub 使用服务端校验完成的配置与依赖创建集线器。
func NewHub(opts Options, deps Dependencies) *Hub {
	h := &Hub{
		opts: opts, deps: deps, sessions: make(map[*Session]struct{}), tenants: make(map[uuid.UUID]*tenant),
		drained: make(chan struct{}), ready: make(chan struct{}), start: make(chan *tenant, opts.Capacity.Connections),
		resolveSlots: make(chan struct{}, opts.Visibility.MaxConcurrency),
		checkSlots:   make(chan struct{}, opts.Visibility.MaxConcurrency),
		records:      newRevocations(opts.Revocation, deps.Clock, deps.Metrics),
	}
	for i := range h.notices {
		h.notices[i] = newNotices()
	}
	return h
}

// Started 在调度循环开始接受连接时关闭。
func (h *Hub) Started() <-chan struct{} { return h.ready }

// Ready 检查连接、设备订阅配额与上游连接状态。
func (h *Hub) Ready() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.readyLocked()
}

func (h *Hub) readyLocked() bool {
	return h.running && !h.stopping && h.downSince.IsZero() &&
		len(h.sessions) < h.opts.Capacity.Connections && h.devices.Load() < int64(h.opts.Capacity.DeviceSubscriptions)
}

// Open 在 HTTP 升级或读取 SSE 请求体前预留连接。调用方无论成功或失败都须调用 Release。
func (h *Hub) Open(c Connection) (*Session, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.readyLocked() || h.pending.Load() >= int64(h.opts.Capacity.Unauthenticated) {
		return nil, ErrUnavailable
	}
	now := h.deps.Clock.Now()
	s := &Session{
		hub: h, conn: c, id: h.deps.IDs.New().String(), created: now, lastRead: now, lastWrite: now,
		waitStart: now, waitBudget: h.opts.Session.AuthenticateTimeout, state: pendingState,
		wake: make(chan struct{}, 1), closed: make(chan struct{}),
	}
	h.sessions[s] = struct{}{}
	h.pending.Add(1)
	h.deps.Metrics.State(pendingState, 1)
	h.deps.Metrics.Connection(c.transport(), 1)
	return s, nil
}

// Run 在退出时保持所有租户工作协程运行，分散关闭客户端，最后停止调度、退订。
func (h *Hub) Run(ctx context.Context) error {
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	var group errgroup.Group
	for k, n := range h.notices {
		group.Go(func() error { n.run(work, h.deps.Clock, k, h.opts.NoticesPerSecond); return nil })
	}
	h.mu.Lock()
	h.running = true
	close(h.ready)
	h.mu.Unlock()
	tick := h.deps.Clock.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			h.drain()
			cancel()
			h.writers.Wait()
			return group.Wait()
		case <-tick.C():
			h.records.prune()
		case t := <-h.start:
			group.Go(func() error { t.run(work); return nil })
		}
	}
}

func (h *Hub) drain() {
	h.mu.Lock()
	h.stopping = true
	all := slices.Collect(maps.Keys(h.sessions))
	h.mu.Unlock()
	if len(all) == 0 {
		return
	}
	start := h.deps.Clock.Now()
	step := h.opts.Session.DrainWindow / time.Duration(len(all))
	for i, s := range all {
		if delay := h.deps.Clock.Until(start.Add(step * time.Duration(i))); delay > 0 {
			select {
			case <-h.drained:
				return
			case <-h.deps.Clock.After(delay):
			}
		}
		s.terminate(termination{code: 1001, reason: "shutdown", cause: ErrUnavailable})
	}
	<-h.drained
}

func (h *Hub) register(s *Session, id Identity) (*tenant, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopping || !h.downSince.IsZero() {
		return nil, ErrUnavailable
	}
	t := h.tenants[id.TenantID]
	if t == nil {
		t = newTenant(h, id.TenantID)
		select {
		case h.start <- t:
			h.tenants[t.id] = t
		default:
			return nil, ErrUnavailable
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.members) >= h.opts.Capacity.ConnectionsPerTenant {
		return nil, quota("connections_per_tenant", h.opts.Capacity.ConnectionsPerTenant)
	}
	if len(t.users[id.UserID]) >= h.opts.Capacity.ConnectionsPerUser {
		return nil, quota("connections_per_user", h.opts.Capacity.ConnectionsPerUser)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending != nil {
		return nil, ErrUnauthorized
	}
	t.addLocked(s, id)
	return t, nil
}

// 在取出的租户上执行信号处理，处理期间不持有整个副本的锁。
func (h *Hub) tenant(id uuid.UUID) *tenant {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.tenants[id]
}

// UpstreamDown 从第一次断开时计时，拒绝新连接。现有会话在中断超过阈值后才暂停。
func (h *Hub) UpstreamDown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.downSince.IsZero() {
		return
	}
	h.downSince = h.deps.Clock.Now()
	for _, t := range h.tenants {
		t.mu.Lock()
		t.downSince = h.downSince
		t.signal()
		t.mu.Unlock()
	}
}

// UpstreamRestored 在重新允许推送前发起权限、部门树核对，另行排队通知丢失。
func (h *Hub) UpstreamRestored() {
	h.mu.Lock()
	defer h.mu.Unlock()
	start := h.downSince
	h.downSince = time.Time{}
	if start.IsZero() {
		return
	}
	for _, t := range h.tenants {
		t.mu.Lock()
		t.downSince = time.Time{}
		t.resetLocked()
		t.eachLocked(func(s *Session) {
			s.pauseLocked(upstreamDown, false)
			s.missingLocked(start)
		})
		t.mu.Unlock()
	}
}

// TenantOverflow 通知当前租户，后续以订阅累计丢弃数补发通知。
func (h *Hub) TenantOverflow(id uuid.UUID) {
	t := h.tenant(id)
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := h.deps.Clock.Now()
	t.eachLocked(func(s *Session) { s.missingLocked(now) })
	if t.checkLossAt.IsZero() {
		t.checkLossAt = now.Add(lossInterval)
		h.deps.Logger.Warn("实时订阅积压，开始核对上游丢弃数", "tenant_id", id.String())
	}
	t.signal()
}
