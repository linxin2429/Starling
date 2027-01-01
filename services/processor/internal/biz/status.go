package biz

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
)

func debounced(e Envelope) bool {
	if e.Kind == SubLogout {
		return e.Reason == "gateway_offline"
	}
	if e.Kind != Disconnect {
		return false
	}
	switch e.Reason {
	case "session_taken_over", "kicked", "credential_reset", "disabled", "deleted",
		"tenant_suspended", "certificate_revoked", "rate_limited":
		return false
	default:
		return true
	}
}

func (w *work) state(online bool) {
	ev := baseEvent(w.e)
	ev.State = &State{
		Online: online, Epoch: w.e.Epoch, Node: w.e.Node, Reason: w.e.Reason,
		Protocol: w.e.Protocol, RemoteAddr: w.e.RemoteAddr,
	}
	if online {
		ev.State.Reason = "connect"
	}
	w.out.events = []Event{ev}
}

func (w *work) delivered() {
	ev := baseEvent(w.e)
	ev.Delivery = &Delivery{
		CommandMID: w.e.DownlinkMID, Node: w.e.Node, ConnectionID: w.e.ConnectionID, Epoch: w.e.Epoch,
	}
	w.out.events = []Event{ev}
}

type device struct {
	tenant, id uuid.UUID
}

type statusPlan struct {
	immediate []*work
	cancel    map[device]DebounceRef
	schedule  map[device]*work
	expired   []*work
}

func (p *Pipeline) plan(jobs []*work) statusPlan {
	plan := statusPlan{cancel: make(map[device]DebounceRef), schedule: make(map[device]*work)}
	now := p.Clock.Now()
	for _, w := range jobs {
		if !w.active() || w.forbiddenSignal() {
			continue
		}
		e := w.e
		key := device{e.TenantID, e.DeviceID}
		switch e.Kind {
		case Connect, SubLogin:
			w.state(true)
			version := max(0, e.Epoch-1)
			if prev, ok := plan.cancel[key]; !ok || version > prev.Version {
				plan.cancel[key] = DebounceRef{TenantID: e.TenantID, DeviceID: e.DeviceID, Version: version}
			}
		case Delivered:
			w.delivered()
		case Disconnect, SubLogout:
			p.planDisconnect(&plan, w, key, now)
		case Publish:
			if len(w.out.events) == 0 {
				w.err = w.out.err
			}
		default:
			w.err = ErrEnvelopeInvalid
		}
		if len(w.out.events) > 0 {
			plan.immediate = append(plan.immediate, w)
		}
	}
	return plan
}

func (p *Pipeline) planDisconnect(plan *statusPlan, w *work, key device, now time.Time) {
	if w.e.Kind == Disconnect && debounced(w.e) {
		switch w.e.Reason {
		case "disconnect", "keepalive_timeout", "connection_lost", "uplink_unavailable",
			"protocol_error", "node_drain", "node_down":
		default:
			w.warning = "unknown_disconnect"
		}
	}
	switch {
	case w.degrade:
		w.warning = "product_config"
		p.Metrics.Degraded(w.warning)
		w.state(false)
	case !debounced(w.e) || w.p.Config.Debounce == 0:
		w.state(false)
	case !w.fireTime().After(now):
		plan.expired = append(plan.expired, w)
	default:
		old := plan.schedule[key]
		if old != nil {
			p.Metrics.Debounce("superseded")
		}
		if old == nil || old.e.Epoch <= w.e.Epoch {
			plan.schedule[key] = w
		}
	}
}

func (w *work) fireTime() time.Time {
	return w.e.ReceiveTime.Add(w.p.Config.Debounce)
}

func (p *Pipeline) cancel(ctx context.Context, refs map[device]DebounceRef) {
	defer func() {
		if recover() != nil {
			p.Metrics.CancelFailure()
		}
	}()
	batch := make([]DebounceRef, 0, len(refs))
	for _, ref := range refs {
		batch = append(batch, ref)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := p.Timers.Cancel(ctx, batch); err != nil {
		p.Metrics.CancelFailure()
	}
}

func (p *Pipeline) schedule(ctx context.Context, pending map[device]*work) {
	timers := make([]DebounceTimer, 0, len(pending))
	jobs := make([]*work, 0, len(pending))
	for _, w := range pending {
		e := w.e
		timers = append(timers, DebounceTimer{
			DebounceRef: DebounceRef{TenantID: e.TenantID, DeviceID: e.DeviceID, Version: e.Epoch},
			FireTime:    w.fireTime(), Payload: e.Bytes,
		})
		jobs = append(jobs, w)
	}
	defer recoverJobs(jobs)
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	res, err := p.Timers.Schedule(call, timers)
	for i, w := range jobs {
		switch {
		case err != nil || i >= len(res):
			w.warning = "scheduler"
			p.Metrics.Degraded(w.warning)
		case res[i] == QuotaExceeded:
			w.warning = "quota"
			p.Metrics.Degraded(w.warning)
		case res[i] == Superseded:
			p.Metrics.Debounce("superseded")
			continue
		case res[i] == Scheduled:
			p.Metrics.Debounce("scheduled")
			continue
		default:
			w.warning = "scheduler"
			p.Metrics.Degraded(w.warning)
		}
		w.state(false)
	}
	p.publishEvents(ctx, jobs)
}

func (w *work) reconnected(s SessionResult) bool {
	return s.Found && s.TenantID == w.e.TenantID && s.DeviceID == w.e.DeviceID &&
		s.Epoch > w.e.Epoch && !s.ConnectTime.After(w.fireTime().Add(time.Second))
}

// leased 返回租约有效的节点。只在至少有一条会因已重连而不发离线时读取一次，整批共用。
func (p *Pipeline) leased(ctx context.Context, jobs []*work, rows []SessionResult) ([]string, error) {
	for i := range min(len(jobs), len(rows)) {
		if jobs[i].reconnected(rows[i]) {
			return p.Sessions.Nodes(ctx)
		}
	}
	return nil, nil
}

// expire 判定已到期的断开。宕机节点可能留下没有索引的会话条目，回收者不会再为它补发离线，
// 因此只有会话所在节点的租约仍然有效，才能以已重连为由不发离线。
// 必须先读会话再读租约。颠倒或并行时，节点可能在两次读取之间被回收，迟到的登记会被误认为已重连。
func (p *Pipeline) expire(ctx context.Context, jobs []*work) {
	devices := make([]DeviceRef, len(jobs))
	for i, w := range jobs {
		devices[i] = DeviceRef{ProductKey: w.e.ProductKey, DeviceName: w.e.DeviceName}
	}
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	res, err := p.Sessions.Lookup(call, devices)
	nodes, leaseErr := p.leased(call, jobs, res)
	for i, w := range jobs {
		switch {
		case err != nil || i >= len(res) || res[i].Err != nil || leaseErr != nil && w.reconnected(res[i]):
			w.warning = "session_read"
			p.Metrics.Degraded(w.warning)
		case w.reconnected(res[i]) && slices.Contains(nodes, res[i].Node):
			p.Metrics.Debounce("reconnected")
			continue
		default:
			p.Metrics.Debounce("offline")
		}
		w.state(false)
	}
	p.publishEvents(ctx, jobs)
}

// Expiry 是一条已验证的防抖到期通知，FireTime 为登记时确定的到期时间。
type Expiry struct {
	Envelope Envelope
	FireTime time.Time
}

// Fire 处理一批到期通知，一次读取全部会话、一起发布，返回与输入一一对应的结果。
// 只看登记时确定的到期时间，重投不会延长防抖窗口。
func (p *Pipeline) Fire(ctx context.Context, expiries []Expiry) []error {
	jobs := make([]work, len(expiries))
	pending := make([]*work, 0, len(expiries))
	for i := range expiries {
		w := &jobs[i]
		w.e = expiries[i].Envelope
		if (w.e.Kind != Disconnect && w.e.Kind != SubLogout) || w.e.Simulated || w.e.InvalidSource {
			w.err = ErrEnvelopeInvalid
			continue
		}
		w.p.Config.Debounce = expiries[i].FireTime.Sub(w.e.ReceiveTime)
		pending = append(pending, w)
	}
	if len(pending) > 0 {
		p.fire(ctx, pending)
	}
	errs := make([]error, len(jobs))
	for i := range jobs {
		p.report(ctx, &jobs[i])
		errs[i] = jobs[i].err
	}
	return errs
}

func (p *Pipeline) fire(ctx context.Context, jobs []*work) {
	defer recoverJobs(jobs)
	ctx, done := p.stage(ctx, "publish", publishBudget)
	defer done()
	p.expire(ctx, jobs)
}
