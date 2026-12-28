package service

import (
	"context"
	"strconv"

	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

// ApplySignal 受信入口只接收 rule 已登记的动作，不接受用户令牌回传。
func (s *Server) ApplySignal(ctx context.Context, in *v1.ApplySignalRequest) (out *v1.ApplySignalResponse, err error) {
	if err := bind(ctx, "rule", in.GetTenantId()); err != nil {
		return nil, err
	}
	start := s.Engine.Clock.Now()
	sig := in.GetSignal()
	kind := "raise"
	if sig.GetSignal() == v1.SignalKind_SIGNAL_KIND_CLEAR {
		kind = "clear"
	}
	duplicate := false
	defer func() { s.Metrics.Signal(ctx, kind, signalResult(out, err, duplicate), s.Engine.Clock.Since(start)) }()
	if proto.Size(in) > s.SignalBytes || proto.Size(sig.GetEvidence()) > 4096 {
		return nil, biz.ErrQuota
	}
	if unknown(in.ProtoReflect()) {
		return nil, biz.ErrInvalid
	}
	c := biz.Command{
		TenantID: in.GetTenantId(), Actor: biz.Actor(ctx), Method: v1.InternalService_ApplySignal_FullMethodName,
		ID: sig.GetActionId(), RequestID: in.GetRequestId(), Entity: "signal", Action: "applied",
	}
	if err := seal(&c, in); err != nil {
		return nil, err
	}
	r, err := s.Engine.Apply(ctx, c, contract.ParseSignal(sig))
	if err != nil {
		return nil, err
	}
	duplicate = r.Duplicate
	return &v1.ApplySignalResponse{
		Outcome: v1.SignalOutcome(r.Outcome), AlarmId: r.AlarmID, Reason: r.Reason,
		CurrentSeq: r.CurrentSeq, Revision: r.Revision, ReviewRequired: r.Review,
	}, nil
}

func signalResult(r *v1.ApplySignalResponse, err error, duplicate bool) string {
	switch {
	case errorx.IsCode(err, errorx.CodeAlreadyExists):
		return "conflict"
	case errorx.IsCode(err, errorx.CodeResourceExhausted):
		return "limited"
	case err != nil:
		return "error"
	case duplicate:
		return "duplicate"
	case r.GetOutcome() == v1.SignalOutcome_SIGNAL_OUTCOME_BUFFERED:
		return "buffered"
	case r.GetOutcome() == v1.SignalOutcome_SIGNAL_OUTCOME_SKIPPED:
		return "skipped"
	case r.GetOutcome() == v1.SignalOutcome_SIGNAL_OUTCOME_STALE:
		return "expired"
	default:
		return "accepted"
	}
}

// GetSignalResult 查询原动作当前已接管的进度，不回放最初的 RPC 结果。
func (s *Server) GetSignalResult(ctx context.Context, in *v1.GetSignalResultRequest,
) (*v1.GetSignalResultResponse, error) {
	if err := bind(ctx, "rule", in.GetTenantId()); err != nil {
		return nil, err
	}
	r, err := s.Engine.SignalResult(ctx, in.GetTenantId(), in.GetActionId())
	if err != nil {
		return nil, err
	}
	return &v1.GetSignalResultResponse{
		Outcome: v1.SignalOutcome(r.Outcome), AlarmId: r.AlarmID, Reason: r.Reason,
		CurrentSeq: r.CurrentSeq, Revision: r.Revision, ReviewRequired: r.Review,
	}, nil
}

// GetSignalTarget 只允许场景动作引用显式开放的当前场景修订。
func (s *Server) GetSignalTarget(ctx context.Context, in *v1.GetSignalTargetRequest,
) (*v1.GetSignalTargetResponse, error) {
	if err := bind(ctx, "rule", in.GetTenantId()); err != nil {
		return nil, err
	}
	spec, err := s.Engine.SceneTarget(ctx, in.GetTenantId(), in.GetPolicyId(), in.GetRevision())
	if err != nil {
		return nil, err
	}
	p := contract.Spec(spec)
	return &v1.GetSignalTargetResponse{
		ProductId: p.GetProductId(), DeviceIds: p.GetDeviceIds(), AllowedSignals: p.GetAllowedSignals(),
		DedupDimensions: p.GetDedupDimensions(),
	}, nil
}

// ListInstanceChanges 锚定历史窗口，按租户连续号返回原始领域事件。
func (s *Server) ListInstanceChanges(ctx context.Context, in *v1.ListInstanceChangesRequest) (
	*v1.ListInstanceChangesResponse, error,
) {
	if err := bind(ctx, "rule", in.GetTenantId()); err != nil {
		return nil, err
	}
	hash := pagination.FilterHash("alarm_changes", in.GetTenantId(), strconv.FormatInt(in.GetAfterSeq(), 10))
	window, err := s.window(in, hash)
	if err != nil {
		return nil, err
	}
	value, err := s.Engine.InstanceChanges(ctx, in.GetTenantId(), window)
	if err != nil {
		return nil, err
	}
	out := &v1.ListInstanceChangesResponse{EarliestSeq: value.Earliest, LastSeq: value.Last, ThroughSeq: value.Through}
	for _, body := range value.Events {
		event := &eventv1.DomainEvent{}
		if err := proto.Unmarshal(body, event); err != nil {
			return nil, biz.ErrHistory.WithCause(err)
		}
		if event.GetTenantId() != in.GetTenantId() || event.GetSource() != "alarm" {
			return nil, biz.ErrHistory
		}
		out.Changes = append(out.Changes, event)
	}
	if len(value.Events) > 0 && value.Next < value.Through {
		key := []string{strconv.FormatInt(value.Through, 10), strconv.FormatInt(value.Next, 10)}
		out.NextPageToken, err = s.Pager.Codec().NextKeyset(true, key, hash)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Server) window(in *v1.ListInstanceChangesRequest, hash string) (biz.ChangeWindow, error) {
	w := biz.ChangeWindow{After: in.GetAfterSeq(), Through: in.GetThroughSeq(), Limit: in.GetPageSize()}
	if w.Limit == 0 {
		w.Limit = 100
	}
	if in.GetPageToken() == "" {
		return w, nil
	}
	token, err := s.Pager.Codec().Decode(in.GetPageToken(), hash)
	if err != nil || len(token.Keyset) != 2 {
		return w, badToken()
	}
	through, err := strconv.ParseInt(token.Keyset[0], 10, 64)
	if err != nil || w.Through != 0 && w.Through != through {
		return w, badToken()
	}
	w.Position, err = strconv.ParseInt(token.Keyset[1], 10, 64)
	if err != nil || w.Position <= w.After || w.Position >= through {
		return w, badToken()
	}
	w.Through = through
	return w, nil
}

// ResolveOnCall 按请求发生时刻查找原始生效排班。
func (s *Server) ResolveOnCall(ctx context.Context, in *v1.ResolveOnCallRequest) (*v1.ResolveOnCallResponse, error) {
	if err := bind(ctx, "notify", in.GetTenantId()); err != nil {
		return nil, err
	}
	ids, revision, err := s.Engine.OnDuty(ctx, in.GetTenantId(), in.GetOnCallGroupId(), contract.Time(in.GetAt()))
	if err != nil {
		return nil, err
	}
	return &v1.ResolveOnCallResponse{UserIds: ids, ScheduleRevision: revision}, nil
}

// CheckNotificationAuthorization 对原通知、动作、审批修订与规范摘要复核所有来源授权。
func (s *Server) CheckNotificationAuthorization(ctx context.Context, in *v1.CheckNotificationAuthorizationRequest) (
	*v1.CheckNotificationAuthorizationResponse, error,
) {
	if err := bind(ctx, "notify", in.GetTenantId()); err != nil {
		return nil, err
	}
	req := biz.Authorization{
		TenantID: in.GetTenantId(), ID: in.GetNotificationId(), ActionID: in.GetActionId(),
		RouteID: in.GetRouteId(), Revision: in.GetRouteRevision(), Digest: in.GetRequestDigest(),
	}
	permit, err := s.Engine.CheckDispatch(ctx, req)
	if err != nil {
		return nil, err
	}
	return &v1.CheckNotificationAuthorizationResponse{
		Authorized: permit.Allowed, ValidUntil: contract.Stamp(permit.ValidUntil), EventType: permit.EventType,
		MergeScope: permit.MergeScope, OriginalMid: permit.OriginalMid, Storm: permit.Storm,
	}, nil
}
