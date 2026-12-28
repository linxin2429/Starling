package biz

import (
	"context"
	"errors"
)

type timerBatch struct {
	work   []Work
	timers []Timer
}

func (b *timerBatch) add(w Work, t Timer) {
	b.work = append(b.work, w)
	b.timers = append(b.timers, t)
}

// ProcessTimers 对同租户新登记和取消意图分别合并上游请求。结果未知和过期的登记仍逐一查询权威状态。
func (e *Engine) ProcessTimers(ctx context.Context, items []Work) error {
	ids, err := timerBatchIDs(items)
	if err != nil {
		return err
	}
	tenant := items[0].TenantID
	snapshots, err := e.read(ctx, tenant, func(ctx context.Context) (map[string]Timer, error) {
		return e.Store.TimerSnapshots(ctx, ids)
	})
	if err != nil {
		return e.batchFailed(ctx, items, err)
	}
	var send, cancel timerBatch
	var verify []Work
	for idx := range items {
		w := items[idx]
		t := snapshots[w.TargetID]
		switch {
		case !e.now().Before(w.LeaseUntil):
			continue
		case t.State == Cancel:
			cancel.add(w, t)
		case t.State == Register && w.Attempt == 1 && e.enabled(tenant):
			send.add(w, t)
		default:
			verify = append(verify, w)
		}
	}
	result := errors.Join(e.submitTimers(ctx, cancel, true), e.submitTimers(ctx, send, false))
	for idx := range verify {
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
		result = errors.Join(result, e.Process(ctx, verify[idx]))
	}
	return result
}

func (e *Engine) submitTimers(ctx context.Context, b timerBatch, cancel bool) error {
	if len(b.work) == 0 {
		return nil
	}
	out, err := e.Peers.RegisterTimers(ctx, b.timers, cancel)
	if err != nil {
		return e.batchFailed(ctx, b.work, err)
	}
	if len(out) != len(b.timers) {
		return e.batchFailed(ctx, b.work, ErrSignal)
	}
	var result error
	for i := range out {
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
		w := b.work[i]
		if err := e.settleTimer(ctx, w, b.timers[i], out[i]); err != nil {
			result = errors.Join(result, e.retry(ctx, w, err))
		}
	}
	return result
}

func (e *Engine) batchFailed(ctx context.Context, items []Work, err error) error {
	result := err
	for i := range items {
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
		if retryErr := e.reschedule(ctx, items[i], err); retryErr != nil {
			result = errors.Join(result, retryErr)
		}
	}
	return result
}

func timerBatchIDs(items []Work) ([]string, error) {
	if len(items) == 0 || len(items) > 500 {
		return nil, ErrInvalid
	}
	tenant := items[0].TenantID
	ids := make([]string, len(items))
	for i := range items {
		if items[i].Kind != TimerWork || items[i].TenantID != tenant {
			return nil, ErrInvalid
		}
		ids[i] = items[i].TargetID
	}

	return ids, nil
}
