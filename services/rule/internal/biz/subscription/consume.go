package subscription

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"

	"golang.org/x/sync/errgroup"
)

// limiter 限制单个副本的载荷工作集。跨副本配额另由持久化存储管理。
type limiter struct {
	mu      sync.Mutex
	tenants map[string]int
	total   int
}

func (l *limiter) enter(tenant string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.total >= 64 || l.tenants[tenant] >= 8 {
		return false
	}
	l.total++
	l.tenants[tenant]++
	return true
}

func (l *limiter) leave(tenant string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.total--
	l.tenants[tenant]--
	if l.tenants[tenant] == 0 {
		delete(l.tenants, tenant)
	}
}

// Pull 限定拉取批量和等待时长，初次选择与最多两次竞争重选均不持锁进行外部访问。
func (s *Service) Pull(ctx context.Context, cmd Command, limit int, wait time.Duration, ws bool) (
	result Batch, permit Permit, err error,
) {
	defer func() {
		if err == nil && len(result.Messages) == 0 {
			s.record(ctx, "pull", "empty")
			return
		}
		s.observe(ctx, "pull", err)
	}()
	if limit == 0 {
		limit = 16
	}
	if cmd.Revision <= 0 || limit < 1 || limit > MaxBatch || wait < 0 ||
		wait > 20*time.Second || (!ws && wait > 2*time.Second) {
		return Batch{}, Permit{}, ErrInvalid
	}
	if !cmd.Actor.App || !cmd.Actor.valid(cmd.Key) {
		return Batch{}, Permit{}, ErrDenied
	}
	if !s.limits.enter(cmd.Key.Tenant) {
		return Batch{}, Permit{}, ErrQuota
	}
	defer s.limits.leave(cmd.Key.Tenant)
	cmd.Method = "pull"
	return s.limitedPull(ctx, cmd, limit, wait)
}

func (s *Service) limitedPull(ctx context.Context, cmd Command, limit int, wait time.Duration) (Batch, Permit, error) {
	// 限额是跨副本租约，结束后立即释放；调用方中途崩溃时也有绝对上限。
	if _, _, err := s.access(ctx, &cmd, "pull"); err != nil {
		return Batch{}, Permit{}, err
	}
	ttl := wait + 5*time.Second
	ctx, cancel := context.WithTimeout(ctx, ttl)
	defer cancel()
	slot, err := s.db.Acquire(ctx, cmd.Key, cmd.Actor, "pull", s.now().Add(ttl))
	if err != nil {
		return Batch{}, Permit{}, err
	}
	defer s.releaseSlot(ctx, cmd.Key, slot)
	end := s.now().Add(wait)
	for range 3 {
		result, permit, err := s.pullOnce(ctx, &cmd, limit, end)
		if !errors.Is(err, ErrConflict) || errorx.From(err).Metadata()["completed_not_replayable"] != "" {
			return result, permit, err
		}
	}
	return Batch{}, Permit{}, ErrConflict
}

func (s *Service) pullOnce(ctx context.Context, cmd *Command, limit int, end time.Time) (Batch, Permit, error) {
	plan, p, err := s.candidates(ctx, cmd, limit, end)
	if err != nil {
		return Batch{}, Permit{}, err
	}
	if plan.Lost != nil {
		if err := s.db.Missing(ctx, cmd.Key, *plan.Lost, plan.Cause); err != nil {
			return Batch{}, Permit{}, err
		}
		if len(plan.Items) == 0 {
			return Batch{}, Permit{}, ErrConflict
		}
	}
	group, err := s.resolveBatch(ctx, cmd.Key, plan.Items)
	if err != nil {
		return Batch{}, Permit{}, err
	}
	if !p.Current() {
		if _, p, err = s.access(ctx, cmd, "pull"); err != nil {
			return Batch{}, Permit{}, err
		}
	}
	p.DispatchUntil, p.Origins = group.expires, group.checks
	r, err := s.commit(ctx, *cmd, p, func(st *Snapshot) (Reply, error) {
		if !s.Writable(p) {
			return Reply{}, ErrUnavailable
		}
		batch, allocErr := st.Allocate(plan, group.items, cmd.Actor, s.now())
		return Reply{Batch: batch}, allocErr
	})
	if err != nil {
		return Batch{}, Permit{}, err
	}
	p.claims = make([]deliveryClaim, len(r.Batch.Messages))
	for i := range r.Batch.Messages {
		m := &r.Batch.Messages[i]
		token, err := TokenDigest(m.Token)
		if err != nil {
			return Batch{}, Permit{}, ErrUnknown.WithCause(err)
		}
		p.claims[i] = deliveryClaim{receipt: Receipt{Position: m.Position, Token: token}, action: m.MessageID}
		p.DispatchUntil = earlier(m.Until, p.DispatchUntil)
	}
	if !s.Writable(p) || ctx.Err() != nil {
		return Batch{}, Permit{}, ErrUnknown
	}
	return r.Batch, p, nil
}

// Writable 在响应写出前再次检查本批次全部不可续期的上界。
func (s *Service) Writable(p Permit) bool {
	if !s.gate.access(&p.binding) {
		return false
	}
	now := s.now()
	for _, origin := range p.Origins {
		if origin == nil || !origin.CanDispatch() {
			return false
		}
	}
	return p.Current() && (p.DispatchUntil.IsZero() || now.Before(p.DispatchUntil)) &&
		(p.Expires.IsZero() || now.Before(p.Expires))
}

func (s *Service) candidates(ctx context.Context, cmd *Command, limit int, end time.Time) (Selection, Permit, error) {
	for {
		st, p, err := s.access(ctx, cmd, "pull")
		if err != nil {
			return Selection{}, Permit{}, err
		}
		now := s.now()
		plan := st.Select(limit, now)
		if !now.Before(end) || !plan.waitable() {
			return plan, p, nil
		}
		delay := min(250*time.Millisecond, end.Sub(now))
		if plan.RetryAt.After(now) {
			delay = min(delay, plan.RetryAt.Sub(now))
		}
		timer := s.clk.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return Selection{}, Permit{}, ctx.Err()
		case <-timer.C():
		}
	}
}

func (plan *Selection) waitable() bool {
	return plan.State == "READY" && len(plan.Items) == 0 && plan.Poison == 0 && plan.Lost == nil
}

type resolved struct {
	items   []Delivery
	checks  []LeaseCheck
	expires time.Time
}

func (s *Service) resolveBatch(ctx context.Context, k Key, plans []Candidate) (resolved, error) {
	var out resolved
	var size int
	for len(plans) > 0 {
		// 每轮至多预读八项，避免一次大批量请求无限放大并发或解密全部不可交付的后缀。
		count := min(len(plans), 8)
		page, err := s.resolvePage(ctx, k, plans[:count])
		if err != nil {
			return resolved{}, err
		}
		for i := range page {
			ev := &page[i]
			if ev.Cause != "" {
				if err := s.noteGap(ctx, k, plans[i].Entry, ev.Cause, len(out.items)); err != nil {
					return resolved{}, err
				}
				return out, nil
			}
			n := len(ev.Delivery.Payload)
			if n == 0 || n > MaxPayload || ev.Expires.IsZero() {
				return resolved{}, ErrUnavailable
			}
			if size+n > MaxBatchBytes {
				return out, nil
			}
			size += n
			out.items = append(out.items, ev.Delivery)
			out.checks = append(out.checks, ev.Origin)
			out.expires = earlier(ev.Expires, out.expires)
		}
		plans = plans[count:]
	}
	return out, nil
}

func (s *Service) resolvePage(ctx context.Context, k Key, plans []Candidate) ([]Evidence, error) {
	page := make([]Evidence, len(plans))
	g, readCtx := errgroup.WithContext(ctx)
	for i := range plans {
		g.Go(func() error {
			var err error
			page[i], err = s.reader.Resolve(readCtx, k, plans[i].Entry, true)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return page, nil
}

// Receive 校验整包后再逐项核对。旧代回执在当前请求已获准时也只返回 STALE_RECEIPT。
func (s *Service) Receive(ctx context.Context, cmd Command, generation int64, items []Receipt) (
	batch ReceiptBatch, p Permit, err error,
) {
	op := cmd.Method
	if op == "extend" {
		op = "renew"
	}
	defer func() { s.observe(ctx, op, err) }()
	if cmd.Revision <= 0 || ValidateReceipts(cmd.Method, generation, items) != nil {
		return ReceiptBatch{}, Permit{}, ErrInvalid
	}
	cmd.Positions = make([]int64, len(items))
	for i := range items {
		cmd.Positions[i] = items[i].Position
	}
	st, p, err := s.access(ctx, &cmd, cmd.Method)
	if err != nil {
		return ReceiptBatch{}, Permit{}, err
	}
	if cmd.Method != "ack" {
		if err := s.verifyHeld(ctx, cmd, st, generation, items); err != nil {
			return ReceiptBatch{}, Permit{}, err
		}
	}
	reply, err := s.commit(ctx, cmd, p, func(current *Snapshot) (Reply, error) {
		b, applyErr := current.Settle(cmd.Method, cmd.Actor, generation, items, s.now())
		return Reply{Receipts: b}, applyErr
	})
	if err != nil {
		return ReceiptBatch{}, Permit{}, err
	}
	if !s.Writable(p) {
		return ReceiptBatch{}, Permit{}, ErrUnknown
	}
	if s.metrics != nil {
		for i := range reply.Receipts.Results {
			s.metrics.SubReceipt(ctx, receiptLabel(reply.Receipts.Results[i].Result))
		}
	}
	return reply.Receipts, p, nil
}

func (s *Service) verifyHeld(ctx context.Context, cmd Command, st *Snapshot, generation int64, items []Receipt) error {
	g, readCtx := errgroup.WithContext(ctx)
	g.SetLimit(8)
	for _, r := range items {
		if !st.ValidReceipt(cmd.Actor, generation, r) || !st.Leases[r.Position].Live(s.now()) {
			continue
		}
		e := st.Entries[r.Position]
		if !st.readable(e, s.now()) {
			continue
		}
		g.Go(func() error {
			ev, err := s.reader.Resolve(readCtx, cmd.Key, e, false)
			if err != nil {
				return err
			}
			if ev.Cause != "" {
				return s.db.Missing(readCtx, cmd.Key, e, ev.Cause)
			}
			return nil
		})
	}
	return g.Wait()
}

func (s *Service) noteGap(ctx context.Context, k Key, e Entry, cause GapCause, n int) error {
	if err := s.db.Missing(ctx, k, e, cause); err != nil {
		return err
	}
	if n == 0 {
		return ErrConflict
	}
	return nil
}

func (s *Service) releaseSlot(ctx context.Context, k Key, slot string) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
	defer cancel()
	if err := s.db.Return(cleanup, k, slot); err != nil {
		s.record(cleanup, "release_slot", "error")
	}
}

func receiptLabel(result string) string {
	switch result {
	case "ACKED", "EXTENDED", "REQUEUED":
		return "accepted"
	case "ALREADY_ACKED":
		return "duplicate"
	case "STALE_RECEIPT":
		return "expired"
	default:
		return "invalid"
	}
}
