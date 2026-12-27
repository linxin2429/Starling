package data

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// Timers 批量登记与取消离线定时器。owner 由服务身份决定。
type Timers struct {
	client  schedulerv1.InternalServiceClient
	circuit *Circuit
}

// NewTimers 使用与 scheduler 的服务身份连接。
func NewTimers(client schedulerv1.InternalServiceClient, circuit *Circuit) *Timers {
	return &Timers{client: client, circuit: circuit}
}

// Schedule 按请求顺序映射登记结果，单条配额不足不计入熔断。
func (s *Timers) Schedule(ctx context.Context, timers []biz.DebounceTimer) ([]biz.ScheduleOutcome, error) {
	done, err := s.circuit.allow()
	if err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer("processor").Start(ctx, "processor.ScheduleTimers")
	defer span.End()
	req := &schedulerv1.ScheduleTimersRequest{Timers: make([]*schedulerv1.TimerSpec, len(timers))}
	for i, t := range timers {
		req.Timers[i] = &schedulerv1.TimerSpec{
			Kind: "debounce", TenantId: t.TenantID.String(), Key: t.DeviceID.String(),
			Version: t.Version, FireTime: timestamppb.New(t.FireTime), Payload: t.Payload,
		}
	}
	res, err := s.client.ScheduleTimers(ctx, req)
	if err == nil && len(res.GetResults()) != len(timers) {
		err = errors.New("processor: 登记结果数不匹配")
	}
	done(err)
	if err != nil {
		return nil, err
	}
	out := make([]biz.ScheduleOutcome, len(timers))
	for i, r := range res.Results {
		switch r.GetOutcome() {
		case schedulerv1.ScheduleResult_OUTCOME_UNSPECIFIED:
			continue
		case schedulerv1.ScheduleResult_OUTCOME_CREATED, schedulerv1.ScheduleResult_OUTCOME_REPLACED,
			schedulerv1.ScheduleResult_OUTCOME_UNCHANGED:
			out[i] = biz.Scheduled
		case schedulerv1.ScheduleResult_OUTCOME_SUPERSEDED:
			out[i] = biz.Superseded
		case schedulerv1.ScheduleResult_OUTCOME_QUOTA_EXCEEDED:
			out[i] = biz.QuotaExceeded
		}
	}
	return out, nil
}

// Cancel 指定每台设备的最大取消版本，零也是有效上限。
func (s *Timers) Cancel(ctx context.Context, refs []biz.DebounceRef) error {
	done, err := s.circuit.allow()
	if err != nil {
		return err
	}
	req := &schedulerv1.CancelTimersRequest{Timers: make([]*schedulerv1.TimerRef, len(refs))}
	for i, r := range refs {
		req.Timers[i] = &schedulerv1.TimerRef{
			Kind: "debounce", TenantId: r.TenantID.String(), Key: r.DeviceID.String(), MaxVersion: new(r.Version),
		}
	}
	_, err = s.client.CancelTimers(ctx, req)
	done(err)
	return err
}
