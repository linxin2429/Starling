package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

func (u *UseCase) enqueue(ctx context.Context, job *dispatch) error {
	c, capacity := job.command, u.opts.QueueCapacity
	if c.Creator == RuleCreator {
		if !u.queueAllowed(ctx, job) {
			return ErrUnavailable
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, u.Clock.Until(job.queuePermit.Until))
		defer cancel()
	}
	added, err := u.Queue.Add(ctx, c, capacity)
	if err != nil || added {
		return err
	}
	if err := u.clean(ctx, c.device()); err != nil {
		return err
	}
	if !u.queueAllowed(ctx, job) {
		return ErrUnavailable
	}
	if added, err = u.Queue.Add(ctx, c, capacity); err != nil || added {
		return err
	}
	return u.resolveFullQueue(ctx, job)
}

func (u *UseCase) resolveFullQueue(ctx context.Context, job *dispatch) error {
	c := job.command
	var err error
	if job.product.ID == uuid.Nil {
		job.product, err = u.Products.Product(ctx, c.product())
		if err != nil {
			return err
		}
	}
	if job.product.RejectNewest {
		return ErrQueueFull
	}
	if !u.queueAllowed(ctx, job) {
		return ErrUnavailable
	}
	id, err := u.Store.EvictFirst(ctx, c.device(), u.Clock.Now())
	if err != nil {
		return err
	}
	if id == uuid.Nil {
		return ErrConflict
	}
	if err := u.Queue.Remove(ctx, c.device(), []uuid.UUID{id}); err != nil {
		return err
	}
	if !u.queueAllowed(ctx, job) {
		return ErrUnavailable
	}
	added, err := u.Queue.Add(ctx, c, u.opts.QueueCapacity)
	if err != nil {
		return err
	}
	if !added {
		return ErrConflict
	}
	return nil
}

// queueAllowed 每次写队列及淘汰前复核原许可。队列清理和产品查询耗时不能延长许可。
func (u *UseCase) queueAllowed(ctx context.Context, job *dispatch) bool {
	c := job.command
	if c.Creator != RuleCreator {
		return true
	}
	p := job.queuePermit
	return c.Rule != nil && u.ruleAllowed(c.TenantID) && ctx.Err() == nil && p.CanDispatch != nil &&
		p.CanDispatch() && c.checkPermit(u.Clock.Now(), p.Until).Result == ""
}

func (u *UseCase) clean(ctx context.Context, device Key) error {
	members, err := u.Queue.Members(ctx, device)
	if err != nil || len(members) == 0 {
		return err
	}
	stale, err := u.Store.StaleMembers(ctx, device, members)
	if err != nil || len(stale) == 0 {
		return err
	}
	return u.Queue.Remove(ctx, device, stale)
}

func (u *UseCase) dequeue(ctx context.Context, c Command) {
	if err := u.Queue.Remove(ctx, c.device(), []uuid.UUID{c.ID}); err != nil {
		// PG 已提交。补发时与满队列入队时都会按 PG 核对并清理。
		u.Metrics.Degraded(ctx, "dequeue", err)
	}
}

func (u *UseCase) recheckSession(ctx context.Context, c Command, out Outcome, original Session) error {
	next, err := u.Sessions.Lookup(ctx, c)
	if err != nil {
		return err
	}
	if next.Node == "" || (out.Result == Draining && next.Epoch <= original.Epoch) {
		return nil
	}
	intent := u.fromHead(c.device(), next.Epoch, next.Connected)
	result, err := u.registerResend(ctx, intent)
	if err != nil || result != TimerSuperseded {
		return err
	}
	_, err = u.registerResend(ctx, u.fromCommand(c, next.Epoch))
	return err
}

// Online 处理上线事件。代标记不完整时即使该设备的索引已丢失也要登记。
func (u *UseCase) Online(ctx context.Context, device Key, epoch int64, connected time.Time) error {
	needed, err := u.Queue.NeedsResend(ctx, device)
	if err != nil || !needed {
		return err
	}
	_, err = u.registerResend(ctx, u.fromHead(device, epoch, connected))
	return err
}

func (u *UseCase) fromHead(device Key, epoch int64, connected time.Time) Intent {
	return Intent{
		TenantID: device.TenantID, Kind: TimerResend, Key: device.ID.String(),
		Version: epoch, FireAt: connected.Add(u.opts.ResendDelay),
	}
}

func (u *UseCase) fromCommand(c Command, epoch int64) Intent {
	return Intent{
		TenantID: c.TenantID, Kind: TimerResend, Key: c.DeviceID.String() + "." + c.ID.String(),
		Version: epoch, FireAt: u.Clock.Now().Add(u.opts.ResendInterval),
	}
}

func (u *UseCase) registerResend(ctx context.Context, intent Intent) (TimerResult, error) {
	result, err := u.apply(ctx, intent)
	if err == nil {
		return result, nil
	}
	u.Metrics.ResendDegraded()
	return result, u.Store.SaveIntent(ctx, intent)
}

func (u *UseCase) resend(ctx context.Context, device Key, start uuid.UUID, epoch int64) error {
	since := u.Clock.Now()
	rows, err := u.Store.Queued(ctx, device, start, u.opts.ResendBatch+1)
	if err != nil {
		return err
	}
	for i := range rows {
		if _, err = u.Queue.Add(ctx, rows[i], 0); err != nil {
			return err
		}
	}
	// 补写后再核对，覆盖读取 QUEUED 之后并发淘汰或取消的成员。
	if err = u.clean(ctx, device); err != nil || len(rows) == 0 {
		return err
	}
	s, err := u.Sessions.Lookup(ctx, rows[0])
	if err != nil || s.Node == "" || s.Epoch != epoch {
		return err
	}
	if staged, err := u.Store.StageResend(ctx, rows[0].Ref, epoch, u.Clock.Now()); err != nil || staged {
		return err
	}
	return u.resendPage(ctx, rows, s, since)
}

func (u *UseCase) resendPage(ctx context.Context, rows []Command, s Session, since time.Time) error {
	var wait *Deferred
	for i := range rows {
		c := rows[i]
		if i == u.opts.ResendBatch || (i > 0 && u.Clock.Since(since) >= 2*time.Second) {
			_, err := u.registerResend(ctx, u.fromCommand(c, s.Epoch))
			if err != nil {
				return err
			}
			break
		}
		job := dispatch{command: c, trigger: ResendTrigger, start: since, session: s}
		res, claimErr := u.claim(ctx, job, 0)
		if paused, ok := errors.AsType[*Deferred](claimErr); ok {
			if wait == nil || paused.Delay < wait.Delay {
				wait = paused
			}
			continue
		}
		if claimErr != nil {
			return claimErr
		}
		if res.stop {
			break
		}
	}
	if wait != nil {
		return wait
	}
	return nil
}
