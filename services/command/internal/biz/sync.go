package biz

import (
	"context"
	"time"
)

func (u *UseCase) synchronous(ctx context.Context, job dispatch, slot *occupancy) (Command, error) {
	c := job.command
	if _, err := u.apply(ctx, c.DeadlineIntent()); err != nil {
		return u.syncFailed(ctx, c, err)
	}
	notify, stop, err := u.Outbound.Subscribe(ctx, c.ID)
	if err != nil {
		return u.syncFailed(ctx, c, err)
	}
	defer stop()
	done := make(chan dispatched, 1)
	slot.remaining.Add(1)
	u.workers.Go(func() {
		defer slot.done()
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lease)
		defer cancel()
		res, err := u.dispatch(writeCtx, job)
		// 确定未写出时即使记录失败也允许重试。其他情况等待记录或截止时间。
		if err == nil || res.err != nil {
			done <- res
		}
	})
	return u.wait(ctx, c, done, notify)
}

func (u *UseCase) syncFailed(ctx context.Context, c Command, cause error) (Command, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lease)
	defer cancel()
	latest, err := u.Store.Change(ctx, c.Ref, func(m *Change) error {
		if m.State == Created && m.DispatchUntil.Equal(c.DispatchUntil) {
			m.UnconfirmedAt = time.Time{}
			m.RequestFailure = ErrUnavailable.Reason()
			m.finish(Failed, m.RequestFailure, u.Clock.Now())
		}
		return nil
	})
	if err == nil && latest.State.Final() && latest.ErrorReason == "" {
		return latest, syncResult(latest)
	}
	return latest, ErrUnavailable.WithMetadata("command", c.Name()).WithCause(cause)
}

func (u *UseCase) wait(ctx context.Context, c Command, done <-chan dispatched,
	notify <-chan struct{},
) (Command, error) {
	timer := u.Clock.NewTimer(max(0, u.Clock.Until(c.Deadline)))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return Command{}, ctx.Err()
		case <-notify:
			notify = nil
			current, err := u.Store.Get(ctx, c.Ref)
			if err == nil && current.State.Final() {
				return current, syncResult(current)
			}
		case res := <-done:
			if res.err != nil {
				return res.command, res.err
			}
			if res.command.State.Final() {
				return res.command, syncResult(res.command)
			}
		case <-timer.C():
			current, err := u.expire(ctx, c.Ref, Sync)
			if err != nil {
				u.Metrics.TimeoutWriteFailed()
				return c, ErrTimeout.WithMetadata("command", c.Name()).WithCause(err)
			}
			return current, syncResult(current)
		}
	}
}

func syncResult(c Command) error {
	switch c.State {
	case Succeeded:
		return nil
	case Failed:
		return failure(c, c.ErrorReason)
	default:
		return ErrTimeout.WithMetadata("command", c.Name())
	}
}
