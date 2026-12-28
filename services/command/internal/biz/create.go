package biz

import (
	"cmp"
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Send 校验调用者和物模型，创建指令与截止意图，然后按照模型规定的方式下发。
func (u *UseCase) Send(ctx context.Context, in Input) (Command, error) {
	start := u.Clock.Now()
	a, err := caller(ctx)
	if err != nil {
		return Command{}, err
	}
	if replay, ok, err := u.replay(ctx, a, in.Request); ok || err != nil {
		return replay, err
	}
	p, d, err := u.prepare(ctx, a, in)
	if err != nil {
		return Command{}, err
	}
	var slot *occupancy
	if p.mode == Sync {
		slot, err = u.reserve(ctx, a.tenant, start, cmp.Or(in.Timeout, u.opts.DefaultTimeout))
		if err != nil {
			return Command{}, err
		}
		defer slot.done()
	}
	c, err := u.build(ctx, a, d, p, in)
	if err != nil {
		return Command{}, err
	}
	session, lookupErr := u.Sessions.Lookup(ctx, c)
	now := u.Clock.Now().Truncate(time.Microsecond)
	if c.Mode == Sync && insufficient(ctx, now, c.Deadline.Sub(c.CreatedAt)) {
		return Command{}, ErrUnavailable
	}
	c.DispatchUntil = now.Add(lease)
	if session.Node != "" && lookupErr == nil {
		c.UnconfirmedAt = now
	}
	if err := u.Store.Create(ctx, c, in.Request); err != nil {
		return u.createError(ctx, a, in.Request, err)
	}
	job := dispatch{
		command: c, trigger: RequestTrigger, start: start, session: session, lookupErr: lookupErr,
		product: p.product, newMarker: !c.UnconfirmedAt.IsZero(),
	}
	if c.Mode == Sync {
		return u.synchronous(ctx, job, slot)
	}
	return u.asynchronous(ctx, job)
}

func (u *UseCase) replay(ctx context.Context, a actor, r Request) (Command, bool, error) {
	existing, err := u.existing(ctx, a.tenant, r)
	if err != nil || existing.Resource == uuid.Nil {
		return Command{}, false, err
	}
	c, err := u.visible(ctx, a, existing.Resource, true)
	if err != nil {
		return Command{}, true, beforeWrite(err)
	}
	switch {
	case c.Mode == Sync && c.State.Final():
		return c, true, syncResult(c)
	case c.Mode == Sync || (c.State == Created && c.DispatchUntil.After(u.Clock.Now())):
		return Command{}, true, ErrConflict.WithMetadata("command", c.Name())
	case existing.ErrorReason != "":
		return c, true, failure(c, existing.ErrorReason)
	default:
		return c, true, nil
	}
}

func (u *UseCase) asynchronous(ctx context.Context, job dispatch) (Command, error) {
	limit := lease
	if job.command.Rule != nil {
		// 调用方可在命令提交后失联，独立记账仍须遵守原动作的首次 RPC 时限。
		limit = ruleAsyncBudget - u.Clock.Since(job.start)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), limit)
	defer cancel()
	res, err := u.dispatch(ctx, job)
	if err != nil {
		// 已提交后不向网关返回允许重建指令的临时错误。
		u.Metrics.Degraded(ctx, "dispatch", err)
		return job.command, nil
	}
	if res.command.State == Failed && res.err != nil {
		return res.command, res.err
	}
	return res.command, nil
}

type occupancy struct {
	remaining atomic.Int32
	release   func()
}

func (o *occupancy) done() {
	if o.remaining.Add(-1) == 0 {
		o.release()
	}
}

func insufficient(ctx context.Context, now time.Time, timeout time.Duration) bool {
	end, ok := ctx.Deadline()
	return ok && end.Sub(now) < timeout+time.Second
}

func (u *UseCase) reserve(ctx context.Context, tid uuid.UUID, start time.Time,
	timeout time.Duration,
) (*occupancy, error) {
	if insufficient(ctx, start, timeout) {
		return nil, errorx.InvalidField("timeout", "请求的截止时间不足")
	}
	release, err := u.syncLimit.acquire(tid)
	if err != nil {
		return nil, err
	}
	u.Metrics.Waiting(1)
	slot := &occupancy{release: func() {
		u.Metrics.Waiting(-1)
		release()
	}}
	slot.remaining.Store(1)
	return slot, nil
}

func (u *UseCase) createError(ctx context.Context, a actor, r Request, err error) (Command, error) {
	if errors.Is(err, ErrDuplicate) {
		if replay, ok, e := u.replay(ctx, a, r); ok || e != nil {
			return replay, e
		}
		return Command{}, ErrConflict
	}
	return Command{}, err
}
