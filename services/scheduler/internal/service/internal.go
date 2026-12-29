// Package service 适配定时器内部 gRPC 方法，身份取自已验签的服务主体。
package service

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// Registrar 是内部接口所需的批量变更用例。
type Registrar interface {
	Schedule(context.Context, string, []biz.Spec) ([]biz.Result, error)
	ScheduleIntents(context.Context, string, []biz.Intent) ([]biz.Result, error)
	Cancel(context.Context, string, []biz.Ref) ([]biz.Result, error)
}

// InternalService 只接受已通过调用方白名单的服务请求。
type InternalService struct {
	schedulerv1.UnimplementedInternalServiceServer
	registrar Registrar
	calendar  Calendar
	budget    *ratelimit.Local
	queries   chan struct{}
	observer  Observer
}

// NewInternalService 创建内部接口实现。
func NewInternalService(r Registrar, c Calendar, clk clock.Clock, o Observer) *InternalService {
	return &InternalService{
		registrar: r, calendar: c, observer: o, queries: make(chan struct{}, 4),
		budget: ratelimit.NewLocal(0, ratelimit.WithClock(clk)),
	}
}

func owner(ctx context.Context) (string, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeService || p.IssuedBy == "" || p.ID != p.IssuedBy {
		return "", errorx.PermissionDenied(errorx.ReasonPermissionDenied, "需要已登记的服务主体")
	}
	return p.IssuedBy, nil
}

func traceParent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return ""
	}
	h := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, h)
	return h.Get("traceparent")
}

func parseTenant(s, path string, i int) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, errorx.InvalidField(fmt.Sprintf(path+".tenant_id", i), "需要非空租户 ID")
	}
	return id, nil
}

func parseTimer(item *schedulerv1.TimerSpec, parent, path string, i int) (biz.Spec, error) {
	id, err := parseTenant(item.GetTenantId(), path, i)
	if err != nil {
		return biz.Spec{}, err
	}
	if err := item.GetFireTime().CheckValid(); err != nil {
		return biz.Spec{}, errorx.InvalidField(fmt.Sprintf(path+".fire_time", i), "到期时间无效")
	}
	return biz.Spec{
		TenantID: id, Key: biz.Key{Kind: item.GetKind(), Name: item.GetKey()}, Version: item.GetVersion(),
		FireAt: item.GetFireTime().AsTime(), Payload: item.GetPayload(), TraceParent: parent,
	}, nil
}

// ScheduleTimers 登记一批可跨租户的定时器，返回同序逐条结果。
func (s *InternalService) ScheduleTimers(ctx context.Context, req *schedulerv1.ScheduleTimersRequest) (
	*schedulerv1.ScheduleTimersResponse, error,
) {
	caller, err := owner(ctx)
	if err != nil {
		return nil, err
	}
	parent := traceParent(ctx)
	specs := make([]biz.Spec, len(req.GetTimers()))
	for i, item := range req.GetTimers() {
		specs[i], err = parseTimer(item, parent, "timers[%d]", i)
		if err != nil {
			return nil, err
		}
	}
	results, err := s.registrar.Schedule(ctx, caller, specs)
	if err != nil {
		s.denied(caller, schedulerv1.InternalService_ScheduleTimers_FullMethodName, err)
		return nil, err
	}
	out, err := scheduleResults(results)
	if err != nil {
		return nil, err
	}
	return &schedulerv1.ScheduleTimersResponse{Results: out}, nil
}

// ScheduleTimerIntents 透传调用方固定的意图 ID，补齐从已验签主体取得的登记方。
func (s *InternalService) ScheduleTimerIntents(ctx context.Context, req *schedulerv1.ScheduleTimerIntentsRequest) (
	*schedulerv1.ScheduleTimerIntentsResponse, error,
) {
	caller, err := owner(ctx)
	if err != nil {
		return nil, err
	}
	parent := traceParent(ctx)
	intents := make([]biz.Intent, len(req.GetIntents()))
	for i, item := range req.GetIntents() {
		id, err := uuid.Parse(item.GetIntentId())
		if err != nil || id.Version() != 7 || id.Variant() != uuid.RFC4122 || item.GetIntentId() != id.String() {
			return nil, errorx.InvalidField(fmt.Sprintf("intents[%d].intent_id", i), "需要小写 UUIDv7 意图标识")
		}
		spec, err := parseTimer(item.GetTimer(), parent, "intents[%d].timer", i)
		if err != nil {
			return nil, err
		}
		intents[i] = biz.Intent{IntentID: id, Spec: spec}
	}
	results, err := s.registrar.ScheduleIntents(ctx, caller, intents)
	if err != nil {
		s.denied(caller, schedulerv1.InternalService_ScheduleTimerIntents_FullMethodName, err)
		return nil, err
	}
	out, err := scheduleResults(results)
	if err != nil {
		return nil, err
	}
	return &schedulerv1.ScheduleTimerIntentsResponse{Results: out}, nil
}

func scheduleResults(results []biz.Result) ([]*schedulerv1.ScheduleResult, error) {
	out := make([]*schedulerv1.ScheduleResult, len(results))
	for i, r := range results {
		dst := &schedulerv1.ScheduleResult{CurrentVersion: r.CurrentVersion}
		switch r.Outcome {
		case biz.Created:
			dst.Outcome = schedulerv1.ScheduleResult_OUTCOME_CREATED
		case biz.Replaced:
			dst.Outcome = schedulerv1.ScheduleResult_OUTCOME_REPLACED
		case biz.Unchanged:
			dst.Outcome = schedulerv1.ScheduleResult_OUTCOME_UNCHANGED
		case biz.Superseded:
			dst.Outcome = schedulerv1.ScheduleResult_OUTCOME_SUPERSEDED
		case biz.QuotaExceeded:
			dst.Outcome = schedulerv1.ScheduleResult_OUTCOME_QUOTA_EXCEEDED
		default:
			return nil, biz.ErrUnavailable
		}
		if r.FireID != uuid.Nil {
			dst.FireId = r.FireID.String()
		}
		out[i] = dst
	}
	return out, nil
}

// CancelTimers 按版本上限取消，保留未设置上限和显式设置为零的区别。
func (s *InternalService) CancelTimers(ctx context.Context, req *schedulerv1.CancelTimersRequest) (
	*schedulerv1.CancelTimersResponse, error,
) {
	caller, err := owner(ctx)
	if err != nil {
		return nil, err
	}
	refs := make([]biz.Ref, len(req.GetTimers()))
	for i, item := range req.GetTimers() {
		id, err := parseTenant(item.GetTenantId(), "timers[%d]", i)
		if err != nil {
			return nil, err
		}
		refs[i] = biz.Ref{
			TenantID: id, Key: biz.Key{Kind: item.GetKind(), Name: item.GetKey()},
			MaxVersion: item.MaxVersion,
		}
	}
	results, err := s.registrar.Cancel(ctx, caller, refs)
	if err != nil {
		s.denied(caller, schedulerv1.InternalService_CancelTimers_FullMethodName, err)
		return nil, err
	}
	out := &schedulerv1.CancelTimersResponse{Results: make([]*schedulerv1.CancelResult, len(results))}
	for i, r := range results {
		dst := &schedulerv1.CancelResult{CurrentVersion: r.CurrentVersion}
		switch r.Outcome {
		case biz.CancelSucceeded:
			dst.Outcome = schedulerv1.CancelResult_OUTCOME_CANCELED
		case biz.NotFound:
			dst.Outcome = schedulerv1.CancelResult_OUTCOME_NOT_FOUND
		case biz.KeptNewer:
			dst.Outcome = schedulerv1.CancelResult_OUTCOME_KEPT_NEWER
		default:
			return nil, biz.ErrUnavailable
		}
		out.Results[i] = dst
	}
	return out, nil
}
