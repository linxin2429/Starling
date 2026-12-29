package biz

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/quota"
)

// 一次性和周期任务共享每个登记方、每个租户的总量预算（ADR-0044）。
type account struct {
	owner  string
	tenant uuid.UUID
}

type timerQuota struct {
	states *quota.Counter[account]
	clock  clock.Clock
	repo   TimerRepo
	logger *slog.Logger
}

type reservation = quota.Reservation[account]

func (q *timerQuota) begin(key account) *reservation {
	return q.states.Begin(key, q.clock, q.count)
}

func (q *timerQuota) count(ctx context.Context, key account, bound int64) (int64, error) {
	return q.repo.CountPending(ctx, key.tenant, key.owner, bound)
}

func (q *timerQuota) finish(ctx context.Context, r *reservation, commit bool) {
	if r.Finish(commit) {
		key := r.Account()
		q.logger.WarnContext(ctx, "定时器配额已满",
			slog.String("owner", key.owner), slog.String("tenant_id", key.tenant.String()))
	}
}
