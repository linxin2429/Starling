package biz

import (
	"context"
	"errors"
	"time"
)

// 后台任务种类，不复用租户或调用者传入的任意字符串。
const (
	RepairTask   = "repair"
	Sync         = "release"
	HandoffSync  = "handoff"
	Gap          = "gap"
	Recheck      = "scope"
	Dispatch     = "dispatch"
	SealBucket   = "bucket"
	TimerWork    = "timer"
	TrackReceipt = "receipt"
	CheckActive  = "active"
)

// Work 每次领取递增 Generation，使崩溃后重领的任务不能被旧结果覆盖。
type Work struct {
	ID, TenantID, Kind, TargetID string
	Version, Generation          int64
	Attempt                      int
	CreatedAt, Due, LeaseUntil   time.Time
	LastReason                   string
	Cursor                       string
}

// Queue 领取先经平台只读索引查到租户，在各自的租户事务内加锁和更新。
type Queue interface {
	Enqueue(ctx context.Context, kind, target string, version int64, due time.Time) error
	Claim(ctx context.Context, now time.Time, lease time.Duration, limit int) ([]Work, error)
	HoldsLease(ctx context.Context, w Work, now time.Time) (bool, error)
	FinishWork(ctx context.Context, w Work, next time.Time, reason string) error
	ReviewGap(ctx context.Context, cursorID string, hold bool) error
	ScheduleReview(ctx context.Context, policyID, recordID string, at time.Time) error
}

func (e *Engine) schedule(ctx context.Context, kind, target string, version int64, due time.Time) error {
	return e.Store.Enqueue(ctx, kind, target, version, due)
}

func (e *Engine) recheck(ctx context.Context, policy string) error {
	return e.schedule(ctx, Recheck, policy, 1, e.now())
}

// Claim 限制单次并发领取量，短事务租约以本地注入时钟计时。
func (e *Engine) Claim(ctx context.Context) ([]Work, error) {
	return e.Store.Claim(ctx, e.now(), e.Config.Lease, e.Config.ClaimSize)
}

// Process 每个任务的网络调用都在事务之外，失败只更新本领取代的下次尝试时间。
func (e *Engine) Process(ctx context.Context, w Work) error {
	return e.retry(ctx, w, e.perform(ctx, w))
}

func (e *Engine) retry(ctx context.Context, w Work, err error) error {
	if err == nil || ctx.Err() != nil {
		return err
	}
	return errors.Join(err, e.reschedule(ctx, w, err))
}

func (e *Engine) reschedule(ctx context.Context, w Work, err error) error {
	return e.Store.InTx(ctx, w.TenantID, func(ctx context.Context) error {
		at := e.now()
		ok, checkErr := e.Store.HoldsLease(ctx, w, at)
		if !ok || checkErr != nil {
			return checkErr
		}
		delay := min(60*time.Second, (2*time.Second)<<min(5, max(0, w.Attempt-1)))
		if w.Kind == Sync || w.Kind == HandoffSync {
			delay = 2 * time.Second
		}
		next := at.Add(delay)
		if w.Kind == Gap && at.Sub(w.CreatedAt) >= e.Config.ManualAfter {
			if err := e.holdGap(ctx, w, classification(err)); err != nil {
				return err
			}
			next = time.Time{}
		}
		return e.Store.FinishWork(ctx, w, next, classification(err))
	})
}

func (e *Engine) holdGap(ctx context.Context, w Work, reason string) error {
	if err := e.Store.ReviewGap(ctx, w.TargetID, true); err != nil {
		return err
	}
	return e.Store.RecordAudit(ctx, Audit{
		Command: auditCommand(w.TenantID, "signal", "review", w.TargetID), State: "REVIEW_REQUIRED",
		Reason: reason, Revision: w.Version,
	})
}

func (e *Engine) perform(ctx context.Context, w Work) error {
	switch w.Kind {
	case RepairTask:
		if e.Repairs == nil {
			return ErrUnavailable
		}
		next, err := e.Repairs.RepairNotification(ctx, w)
		if err != nil {
			return err
		}
		return e.deferTo(ctx, w, next)
	case Sync, HandoffSync:
		return e.synchronize(ctx, w)
	case Gap:
		return e.recoverGap(ctx, w)
	case Recheck:
		return e.reconsider(ctx, w)
	case Dispatch, SealBucket:
		return e.dispatch(ctx, w)
	case TimerWork:
		return e.register(ctx, w)
	case TrackReceipt:
		return e.receipt(ctx, w)
	case CheckActive:
		return e.checkActive(ctx, w)
	default:
		return ErrInvalid
	}
}

func (e *Engine) complete(ctx context.Context, w Work, fn func(context.Context, *Work) (time.Time, error)) error {
	return e.Store.InTx(ctx, w.TenantID, func(ctx context.Context) error {
		ok, err := e.Store.HoldsLease(ctx, w, e.now())
		if err != nil || !ok {
			return err
		}
		next, err := fn(ctx, &w)
		if err != nil {
			return err
		}
		if !e.now().Before(w.LeaseUntil) {
			return ErrConflict
		}
		return e.Store.FinishWork(ctx, w, next, "")
	})
}

func (e *Engine) deferTo(ctx context.Context, w Work, next time.Time) error {
	return e.complete(ctx, w, func(context.Context, *Work) (time.Time, error) { return next, nil })
}

// Reconcile 只允许按原始待复核记录唤醒恢复路径，不接受新信号内容。
func (e *Engine) Reconcile(ctx context.Context, c Command, id string) (bool, error) {
	r, err := e.GetConfig(ctx, c, Policy)
	if err != nil {
		return false, err
	}
	if r.Stopped() || !e.enabled(c.TenantID) {
		return false, ErrState
	}
	return e.write(ctx, c, func(ctx context.Context, _ *Audit) (bool, error) {
		err := e.Store.ScheduleReview(ctx, c.ID, id, e.now())
		return err == nil, err
	})
}
