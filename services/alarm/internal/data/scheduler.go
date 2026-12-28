package data

import (
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"time"

	schedv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

// RegisterTimers 批量登记相同版本的定时器。上游已有更新版本时禁止擅自增加代次。
func (c *Clients) RegisterTimers(ctx context.Context, timers []biz.Timer, cancel bool) ([]biz.Timer, error) {
	ctx, stop := service(ctx, 3*time.Second)
	defer stop()
	if cancel {
		return c.cancel(ctx, timers)
	}
	req := &schedv1.ScheduleTimersRequest{Timers: contract.Map(timers, func(t biz.Timer) *schedv1.TimerSpec {
		return &schedv1.TimerSpec{
			TenantId: t.TenantID, Kind: t.Kind, Key: t.Key, Version: t.Version, FireTime: contract.Stamp(t.FireAt),
		}
	})}
	reply, err := c.Scheduler.ScheduleTimers(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(reply.GetResults()) != len(timers) {
		return nil, biz.ErrUnavailable
	}
	out := slices.Clone(timers)
	for index, row := range reply.GetResults() {
		t := &out[index]
		switch row.GetOutcome() {
		case schedv1.ScheduleResult_OUTCOME_CREATED, schedv1.ScheduleResult_OUTCOME_REPLACED,
			schedv1.ScheduleResult_OUTCOME_UNCHANGED:
			if row.GetCurrentVersion() != t.Version || !biz.IsID(row.GetFireId()) {
				return nil, biz.ErrSignal
			}
			t.FireID, t.State = row.GetFireId(), biz.Registered
		case schedv1.ScheduleResult_OUTCOME_SUPERSEDED:
			t.State = biz.Verify
		case schedv1.ScheduleResult_OUTCOME_QUOTA_EXCEEDED:
			return nil, biz.ErrQuota
		default:
			return nil, biz.ErrUnavailable
		}
	}
	return out, nil
}

func (c *Clients) cancel(ctx context.Context, timers []biz.Timer) ([]biz.Timer, error) {
	req := &schedv1.CancelTimersRequest{Timers: contract.Map(timers, func(t biz.Timer) *schedv1.TimerRef {
		return &schedv1.TimerRef{TenantId: t.TenantID, Kind: t.Kind, Key: t.Key, MaxVersion: new(t.Version)}
	})}
	reply, err := c.Scheduler.CancelTimers(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(reply.GetResults()) != len(timers) {
		return nil, biz.ErrUnavailable
	}
	out := slices.Clone(timers)
	for index, row := range reply.GetResults() {
		switch row.GetOutcome() {
		case schedv1.CancelResult_OUTCOME_CANCELED, schedv1.CancelResult_OUTCOME_NOT_FOUND,
			schedv1.CancelResult_OUTCOME_KEPT_NEWER:
			out[index].State = biz.Canceled
		default:
			return nil, biz.ErrUnavailable
		}
	}
	return out, nil
}

// CheckTimer 仅返回同一所有者的权威快照，业务层再核对时间、代次、摘要和当前资格。
func (c *Clients) CheckTimer(ctx context.Context, t biz.Timer) (biz.Proof, error) {
	ctx, cancel := service(ctx, time.Second)
	defer cancel()
	p, err := c.Scheduler.GetTimer(ctx, &schedv1.GetTimerRequest{TenantId: t.TenantID, Kind: t.Kind, Key: t.Key})
	if err != nil {
		return biz.Proof{}, err
	}
	if p.GetOwner() != "alarm" || len(p.GetPayloadDigest()) != sha256.Size {
		return biz.Proof{}, biz.ErrSignal
	}
	return biz.Proof{
		TenantID: p.GetTenantId(), Kind: p.GetKind(), Key: p.GetKey(),
		Version: p.GetCurrentVersion(), FireID: p.GetFireId(),
		FireAt: contract.Time(p.GetFireTime()), PayloadDigest: [sha256.Size]byte(p.GetPayloadDigest()),
		Authoritative: true,
		State:         strings.TrimPrefix(p.GetState().String(), "TIMER_STATE_"),
	}, nil
}
