package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// ResendCursor 描述同一设备一轮有序补发。Ref.ID 是进度标识，Start 是待处理的指令标识。
type ResendCursor struct {
	Ref
	Epoch        int64
	Start, Owner uuid.UUID
}

// ReviewResend 在领取事务提交后顺序复核、写出和结算整页。重启后依据 PG 现状跳过已完成项。
func (u *UseCase) ReviewResend(ctx context.Context, ref Ref) error {
	since := u.Clock.Now()
	ctx, cancel := context.WithTimeout(ctx, lease)
	defer cancel()
	interval := max(time.Second, u.opts.ResendInterval)
	page, err := u.Store.TakeResend(ctx, ref, since, since.Add(lease+interval))
	if err != nil || page.Owner == uuid.Nil {
		return err
	}
	next, err := u.sendOrdered(ctx, page, since)
	if err != nil {
		return err
	}
	now := u.Clock.Now()
	return u.Store.AdvanceResend(ctx, page, next, now, now.Add(interval))
}

func (u *UseCase) sendOrdered(ctx context.Context, page ResendCursor, since time.Time) (uuid.UUID, error) {
	device := Key{TenantID: page.TenantID, ID: page.DeviceID}
	batch := min(5, u.opts.ResendBatch)
	rows, err := u.Store.Queued(ctx, device, page.Start, batch+1)
	if err != nil || len(rows) == 0 {
		return uuid.Nil, err
	}
	s, err := u.Sessions.Lookup(ctx, rows[0])
	if err != nil || s.Node == "" || s.Epoch != page.Epoch {
		return uuid.Nil, err
	}
	for i := range rows {
		c := rows[i]
		if i == batch || i > 0 && u.Clock.Since(since) >= 2*time.Second {
			return c.ID, nil
		}
		if err := ctx.Err(); err != nil {
			return uuid.Nil, err
		}
		if _, err := u.Queue.Add(ctx, c, 0); err != nil {
			return uuid.Nil, err
		}
		job := dispatch{command: c, trigger: ResendTrigger, session: s, start: since, ordered: true}
		result, err := u.claim(ctx, job, 0)
		if _, ok := errors.AsType[*Deferred](err); ok {
			// 前一尝试尚未结束，下一轮从该项继续。明确拒绝或单条失败则照常前移。
			return c.ID, nil
		}
		if err != nil || result.stop {
			return uuid.Nil, err
		}
	}
	return uuid.Nil, nil
}
