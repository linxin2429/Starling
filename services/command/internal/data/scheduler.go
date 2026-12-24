package data

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/sony/gobreaker/v2"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Scheduler 将登记和取消分别组批。配额超限和参数错误不会触发平台熔断。
type Scheduler struct {
	client  schedulerv1.InternalServiceClient
	breaker *gobreaker.CircuitBreaker[[]biz.TimerResult]
}

// NewScheduler 仅对连续的平台故障打开熔断，同一秒内允许有限重试。
func NewScheduler(client schedulerv1.InternalServiceClient, failures uint32, recoverAfter time.Duration) *Scheduler {
	settings := gobreaker.Settings{
		Name: "command.scheduler", MaxRequests: 1, Timeout: recoverAfter,
		ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= failures },
		IsExcluded: func(err error) bool {
			return errors.Is(err, context.Canceled) || errorx.IsReason(err, errorx.ReasonInvalidArgument)
		},
	}
	return &Scheduler{client: client, breaker: gobreaker.NewCircuitBreaker[[]biz.TimerResult](settings)}
}

// Apply 使用一秒总预算，原样保留 scheduler 逐条结果的顺序。
func (s *Scheduler) Apply(ctx context.Context, items []biz.Intent) ([]biz.TimerResult, error) {
	if len(items) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(principal.WithToken(ctx, ""), time.Second)
	defer cancel()
	result, err := s.breaker.Execute(func() ([]biz.TimerResult, error) {
		if items[0].Cancel {
			return s.cancel(ctx, items)
		}
		return s.schedule(ctx, items)
	})
	if err == nil {
		return result, nil
	}
	return nil, schedulerError(err)
}

func schedulerError(err error) error {
	if errorx.IsReason(err, errorx.ReasonInvalidArgument) {
		for field := range errorx.From(err).Metadata() {
			suffix, ok := strings.CutPrefix(field, "field.timers[")
			if !ok {
				continue
			}
			raw, _, ok := strings.Cut(suffix, "]")
			if !ok {
				continue
			}
			if index, e := strconv.Atoi(raw); e == nil && index >= 0 {
				return &biz.InvalidTimer{Index: index}
			}
		}
	}
	return biz.ErrUnavailable.WithCause(err)
}

func (s *Scheduler) schedule(ctx context.Context, items []biz.Intent) ([]biz.TimerResult, error) {
	specs := make([]*schedulerv1.TimerSpec, len(items))
	for i := range items {
		t := &items[i]
		specs[i] = &schedulerv1.TimerSpec{
			TenantId: t.TenantID.String(), Kind: t.Kind, Key: t.Key, Version: t.Version, FireTime: stamp(t.FireAt),
		}
	}
	resp, err := s.client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: specs})
	if err != nil {
		return nil, err
	}
	if len(resp.GetResults()) != len(items) {
		return nil, biz.ErrUnavailable
	}
	out := make([]biz.TimerResult, len(items))
	for i, r := range resp.GetResults() {
		switch r.GetOutcome() {
		case schedulerv1.ScheduleResult_OUTCOME_SUPERSEDED:
			out[i] = biz.TimerSuperseded
		case schedulerv1.ScheduleResult_OUTCOME_QUOTA_EXCEEDED:
			out[i] = biz.TimerQuota
		case schedulerv1.ScheduleResult_OUTCOME_CREATED, schedulerv1.ScheduleResult_OUTCOME_REPLACED,
			schedulerv1.ScheduleResult_OUTCOME_UNCHANGED:
			out[i] = biz.TimerDone
		default:
			return nil, biz.ErrUnavailable
		}
	}
	return out, nil
}

func (s *Scheduler) cancel(ctx context.Context, items []biz.Intent) ([]biz.TimerResult, error) {
	refs := make([]*schedulerv1.TimerRef, len(items))
	for i := range items {
		t := &items[i]
		refs[i] = &schedulerv1.TimerRef{
			TenantId: t.TenantID.String(), Kind: t.Kind, Key: t.Key, MaxVersion: new(t.Version),
		}
	}
	resp, err := s.client.CancelTimers(ctx, &schedulerv1.CancelTimersRequest{Timers: refs})
	if err != nil {
		return nil, err
	}
	if len(resp.GetResults()) != len(items) {
		return nil, biz.ErrUnavailable
	}
	for _, r := range resp.GetResults() {
		switch r.GetOutcome() {
		case schedulerv1.CancelResult_OUTCOME_CANCELED, schedulerv1.CancelResult_OUTCOME_NOT_FOUND,
			schedulerv1.CancelResult_OUTCOME_KEPT_NEWER:
		default:
			return nil, biz.ErrUnavailable
		}
	}
	return make([]biz.TimerResult, len(items)), nil
}
