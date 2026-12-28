package dispatch

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

const (
	pollInterval = 100 * time.Millisecond
	maxHints     = 256
)

type hints struct {
	mu    sync.Mutex
	queue []hint
}

type hint struct {
	biz.Offer
	next time.Time
}

func (h *hints) add(now time.Time, offers []biz.Offer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.queue = slices.DeleteFunc(h.queue, func(v hint) bool { return !now.Before(v.ExpireTime) })
	for _, o := range offers {
		if len(h.queue) >= maxHints {
			return
		}
		if slices.ContainsFunc(h.queue, func(existing hint) bool {
			return existing.JobID == o.JobID && existing.Generation == o.Generation
		}) {
			continue
		}
		o.ExpireTime = o.ExpireTime.UTC()
		h.queue = append(h.queue, hint{Offer: o})
	}
}

func (h *hints) remove(lease biz.Lease) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.queue = slices.DeleteFunc(h.queue, func(v hint) bool {
		return v.JobID == lease.JobID && v.Generation == lease.Generation
	})
}

// Offer 只轮转不含业务内容的短租提示。提示丢失或多进程看到同一项都不改变真实许可。
func (s *Store) Offer(ctx context.Context) (biz.Offer, error) {
	if err := ctx.Err(); err != nil {
		return biz.Offer{}, err
	}
	h := &s.hints
	h.mu.Lock()
	defer h.mu.Unlock()
	now := s.now()
	for i := range h.queue {
		item := h.queue[i]
		if !now.Before(item.ExpireTime) || now.Before(item.next) || !item.Operation.AllowedBy(s.gate, item.TenantID) {
			continue
		}
		item.next = now.Add(250 * time.Millisecond)
		copy(h.queue[i:], h.queue[i+1:])
		h.queue[len(h.queue)-1] = item
		item.TargetKey = bytes.Clone(item.TargetKey)
		return item.Offer, nil
	}
	return biz.Offer{}, nil
}

// Name 标识派发短租和失联回收组件。
func (*Store) Name() string { return "notify.dispatch" }

// Run 扫描最多 64 项到期工作，按快照周期结算高频候选扫描。取消后不再建立新短租。
func (s *Store) Run(ctx context.Context) error {
	ticker := s.clk.NewTicker(pollInterval)
	defer ticker.Stop()
	snapshot := s.now()
	pickup, cursor := snapshot, emptyCursor
	for ctx.Err() == nil {
		var err error
		measure := !s.now().Before(snapshot)
		if measure {
			err = errors.Join(s.scans.due.Flush(ctx), s.scans.pickup.Flush(ctx))
			snapshot = s.now().Add(snapshotInterval)
		}
		err = errors.Join(err, s.poll(ctx))
		if !s.now().Before(pickup) {
			var refreshErr error
			cursor, refreshErr = s.pickup(ctx, cursor)
			err = errors.Join(err, refreshErr)
			pickup = s.now().Add(500 * time.Millisecond)
		}
		if measure {
			err = errors.Join(err, s.snapshot(ctx))
		}
		if err != nil && ctx.Err() == nil {
			log.From(ctx).ErrorContext(ctx, "通知派发工作扫描失败", "reason", errorx.From(err).Reason())
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
		}
	}
	return nil
}

func (s *Store) candidates(ctx context.Context) ([]string, error) {
	var tenants []string
	err := s.scans.due.Run(ctx, func(ctx context.Context) (int64, error) {
		err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			q := s.platform.Conn(ctx).Raw(`SELECT tenant_id FROM notify_dispatch_due
			WHERE due_at<=? ORDER BY turn,due_at,shard,id LIMIT 4`, s.now()).Scan(&tenants)
			return db.MapError(q.Error)
		}, db.ReadOnly())
		return int64(len(tenants)), err
	})
	return tenants, err
}

func (s *Store) poll(ctx context.Context) error {
	tenants, err := s.candidates(ctx)
	if err != nil {
		return err
	}
	var scanErr error
	for _, t := range tenants {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var offers []biz.Offer
		err := s.tx(ctx, t, func(ctx context.Context) error {
			offers = nil
			return s.claimTenant(ctx, t, &offers)
		})
		if err != nil {
			scanErr = errors.Join(scanErr, err)
			continue
		}
		s.hints.add(s.now(), offers)
	}
	return scanErr
}

func (s *Store) claimTenant(ctx context.Context, t string, offers *[]biz.Offer) error {
	ctx, span := s.tracer.Start(ctx, "notify.Reconcile")
	defer span.End()
	var lock string
	q := s.db.Conn(ctx).Raw(`SELECT id FROM notify_dispatch_due
		WHERE tenant_id=? AND due_at<=? FOR UPDATE SKIP LOCKED`, t, s.now()).Scan(&lock)
	if q.Error != nil || q.RowsAffected == 0 {
		return db.MapError(q.Error)
	}
	var jobs []work
	q = s.db.Conn(ctx).Raw(`SELECT id,tenant_id,dispatch_id,state,attempt_id,operation,due_at,
		deadline,lease_until,local_only,generation,failures FROM notify_dispatch_work
		WHERE tenant_id=? AND due_at<=? ORDER BY due_at,id LIMIT 16 FOR UPDATE SKIP LOCKED`,
		t, s.now()).Scan(&jobs)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	for i := range jobs {
		if err := s.inspectDue(ctx, &jobs[i], offers); err != nil {
			return err
		}
	}
	return s.refresh(ctx, t, true)
}

func (s *Store) inspectDue(ctx context.Context, w *work, offers *[]biz.Offer) error {
	d, err := s.record(ctx, w.TenantID, w.DispatchID)
	if err != nil {
		return err
	}
	now := s.now()
	if w.State == "SENDING" {
		return s.recover(ctx, d, w, now)
	}
	if d.Disputed || w.LocalOnly || !now.Before(w.Deadline) {
		return s.local(ctx, d, w, now)
	}
	if !w.Operation.AllowedBy(s.gate, w.TenantID) {
		// 暂停新动作，保留未完成工作和原截止，不改动已发送的查证义务。
		return s.pause(ctx, w, now)
	}
	if w.Operation == biz.Query {
		before := d.Update
		d.Advance(now)
		if !now.Add(8 * time.Second).Before(d.ReconcileUntil) {
			return s.save(ctx, d, d.Follow(now, 0), !before.Equal(d.Update))
		}
		if !d.Equal(before) {
			if err := s.persist(ctx, d); err != nil {
				return err
			}
			if err := s.hooks.Settle(ctx, d.Update); err != nil {
				return err
			}
		}
	}
	return s.lease(ctx, w, d, offers, now)
}

func (s *Store) local(ctx context.Context, d *record, w *work, now time.Time) error {
	before := d.Update
	var step biz.Step
	switch {
	case d.Disputed:
		d.ReceiptPending, d.Retryable, d.CanQuery = false, false, false
	case w.Operation == biz.Query:
		step = d.Follow(now, 0)
	case d.Retryable:
		d.Retryable = false
	default:
		step = d.Stop(w.Operation, now, "EXPIRED", false)
	}
	return s.save(ctx, d, step, !before.Equal(d.Update))
}

func (s *Store) lease(ctx context.Context, w *work, d *record, offers *[]biz.Offer, now time.Time) error {
	until := earlier(w.Deadline, now.Add(biz.WorkLease))
	q := s.db.Conn(ctx).Exec(`UPDATE notify_dispatch_work SET state='LEASED',generation=generation+1,
		wait_hmac=NULL,
		lease_until=?,due_at=?,updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=?
		AND state IN ('LEASED','PENDING') AND generation=? AND due_at<=?`,
		until, until, now, w.TenantID, w.ID, w.Generation, now)
	if err := once(q); err != nil {
		return err
	}
	*offers = append(*offers, biz.Offer{
		Lease:     biz.Lease{TenantID: w.TenantID, JobID: w.ID, Generation: w.Generation + 1, ExpireTime: until},
		Operation: w.Operation, Channel: d.Channel, TargetKey: d.TargetKey,
	})
	return nil
}
