package service

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// Calendar 提供按调用身份隔离的权威查询与周期变更。
type Calendar interface {
	Change(context.Context, biz.CronChange) (biz.CronResult, error)
	GetTimer(context.Context, biz.TimerKey) (*biz.TimerProof, error)
	GetCron(context.Context, biz.CronKey) (*biz.CronSchedule, error)
	History(context.Context, biz.CronQuery) (biz.CronPage, error)
}

// Observer 记录查询结果及权限码允许但对象种类拒绝的调用。
type Observer interface {
	CronQuery(method, result string)
	InternalCall(caller, method, result string)
}

func (s *InternalService) denied(caller, method string, err error) {
	if s.observer != nil && errorx.IsReason(err, errorx.ReasonPermissionDenied) {
		s.observer.InternalCall(caller, method, authz.CallDenied)
	}
}

// scope 从已验签主体取得 owner。查询共用日常预算，流水核对额外保留 20 次每秒。
func (s *InternalService) scope(ctx context.Context, tenant, name, op string) (biz.CronKey, error) {
	var k biz.CronKey
	caller, err := owner(ctx)
	if err != nil {
		return k, err
	}
	id, err := uuid.Parse(tenant)
	if err != nil || id == uuid.Nil || tenant != id.String() {
		return k, errorx.InvalidField("tenant_id", "需要非空租户 UUID")
	}
	k = biz.CronKey{TenantID: id, Owner: caller, Name: name}
	limit, bucket := 100, "query"
	switch op {
	case "upsert":
		limit, bucket = 5, op
	case "disable":
		limit, bucket = 10, op
	case "timer":
		// 一次性证据查询不消耗日历预算。
		return k, nil
	}
	prefix := caller + "." + tenant + "."
	r, err := ratelimit.Allow(ctx, s.budget, prefix+bucket, ratelimit.PerSecond(limit))
	if err == nil && !r.Allowed && op == "history" {
		r, err = ratelimit.Allow(ctx, s.budget, prefix+"history", ratelimit.PerSecond(20))
	}
	if err != nil {
		return k, biz.ErrUnavailable.WithCause(err)
	}
	return k, r.Err()
}

func timestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func (s *InternalService) acquire(ctx context.Context) error {
	select {
	case s.queries <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *InternalService) release() { <-s.queries }

func (s *InternalService) observe(method string, err error, truncated bool) {
	result := "success"
	if err != nil {
		result = "error"
	} else if truncated {
		result = "truncated"
	}
	s.observer.CronQuery(method, result)
}

// GetTimer 返回一次性登记的单代主库证据，不携带原始载荷。
func (s *InternalService) GetTimer(ctx context.Context, req *schedulerv1.GetTimerRequest) (
	out *schedulerv1.GetTimerResponse, err error,
) {
	defer func() { s.observe("GetTimer", err, false) }()
	k, err := s.scope(ctx, req.GetTenantId(), req.GetKey(), "timer")
	if err != nil {
		return nil, err
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	proof, err := s.calendar.GetTimer(ctx, biz.TimerKey{
		Owner: k.Owner, TenantID: k.TenantID, Key: biz.Key{Kind: req.GetKind(), Name: k.Name},
	})
	if err != nil {
		s.denied(k.Owner, schedulerv1.InternalService_GetTimer_FullMethodName, err)
		return nil, err
	}
	out = &schedulerv1.GetTimerResponse{
		Owner: proof.Owner, TenantId: proof.TenantID.String(), Kind: proof.Kind, Key: proof.Name,
		CurrentVersion: proof.Version, EndedTime: timestamp(proof.EndedAt),
	}
	switch proof.State {
	case biz.Pending:
		out.State = schedulerv1.TimerState_TIMER_STATE_PENDING
	case biz.Fired:
		out.State = schedulerv1.TimerState_TIMER_STATE_FIRED
	case biz.Canceled:
		out.State = schedulerv1.TimerState_TIMER_STATE_CANCELED
		return out, nil
	default:
		return nil, biz.ErrUnavailable
	}
	out.FireId, out.PayloadDigest = proof.FireID.String(), proof.PayloadDigest
	out.FireTime, out.ScheduleTime = timestamp(proof.FireAt), timestamp(proof.ScheduledAt)
	return out, nil
}

func (s *InternalService) change(ctx context.Context, c biz.CronChange, id string) (biz.CronResult, error) {
	if id != "" {
		request, err := uuid.Parse(id)
		if err != nil || request == uuid.Nil || request.String() != id {
			return biz.CronResult{}, errorx.InvalidField("request_id", "需要 UUIDv4")
		}
		c.RequestID = request
	}
	if err := s.acquire(ctx); err != nil {
		return biz.CronResult{}, err
	}
	defer s.release()
	return s.calendar.Change(ctx, c)
}

func outcome(o biz.Outcome) schedulerv1.CronOutcome {
	switch o {
	case biz.Created:
		return schedulerv1.CronOutcome_CRON_OUTCOME_CREATED
	case biz.Replaced:
		return schedulerv1.CronOutcome_CRON_OUTCOME_REPLACED
	case biz.Unchanged:
		return schedulerv1.CronOutcome_CRON_OUTCOME_UNCHANGED
	case biz.Superseded:
		return schedulerv1.CronOutcome_CRON_OUTCOME_SUPERSEDED
	case biz.KeptNewer:
		return schedulerv1.CronOutcome_CRON_OUTCOME_KEPT_NEWER
	case biz.DisableSucceeded:
		return schedulerv1.CronOutcome_CRON_OUTCOME_DISABLED
	default:
		return schedulerv1.CronOutcome_CRON_OUTCOME_UNSPECIFIED
	}
}

// UpsertCron 用实际调用者与请求租户组成身份，按修订条件整体替换定义。
func (s *InternalService) UpsertCron(ctx context.Context, req *schedulerv1.UpsertCronRequest) (
	*schedulerv1.UpsertCronResponse, error,
) {
	k, err := s.scope(ctx, req.GetTenantId(), req.GetKey(), "upsert")
	if err != nil {
		return nil, err
	}
	if err := req.GetStartTime().CheckValid(); err != nil {
		return nil, errorx.InvalidField("start_time", "生效时间无效")
	}
	var policy biz.Policy
	switch req.GetMisfirePolicy() {
	case schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST:
		policy = biz.Latest
	case schedulerv1.MisfirePolicy_MISFIRE_POLICY_SKIP:
		policy = biz.Skip
	default:
		return nil, errorx.InvalidField("misfire_policy", "漏点策略无效")
	}
	res, err := s.change(ctx, biz.CronChange{
		CronKey: k,
		Definition: biz.Definition{
			Revision: req.GetRevision(), Expression: req.GetExpression(), TimeZone: req.GetTimeZone(),
			TZDBVersion: req.GetTzdbVersion(), Policy: policy, StartAt: new(req.GetStartTime().AsTime()),
			Payload: req.GetPayload(), TraceParent: traceParent(ctx),
		},
	}, req.GetRequestId())
	if err != nil {
		return nil, err
	}
	return &schedulerv1.UpsertCronResponse{
		Outcome: outcome(res.Outcome), CurrentRevision: res.Revision, Active: res.Active,
		NextFireTime: timestamp(res.NextAt),
	}, nil
}

// DisableCron 持久化停用上界，若更高修订已生效则返回其当前状态。
func (s *InternalService) DisableCron(ctx context.Context, req *schedulerv1.DisableCronRequest) (
	*schedulerv1.DisableCronResponse, error,
) {
	k, err := s.scope(ctx, req.GetTenantId(), req.GetKey(), "disable")
	if err != nil {
		return nil, err
	}
	res, err := s.change(ctx, biz.CronChange{
		CronKey: k, Definition: biz.Definition{Revision: req.GetMaxRevision()}, Disable: true,
	}, req.GetRequestId())
	if err != nil {
		return nil, err
	}
	return &schedulerv1.DisableCronResponse{
		Outcome: outcome(res.Outcome), CurrentRevision: res.Revision, Active: res.Active,
	}, nil
}

// GetCron 返回当前定义及独立的流水、待发水位，不返回载荷或追踪信息。
func (s *InternalService) GetCron(ctx context.Context, req *schedulerv1.GetCronRequest) (
	out *schedulerv1.GetCronResponse, err error,
) {
	defer func() { s.observe("GetCron", err, false) }()
	k, err := s.scope(ctx, req.GetTenantId(), req.GetKey(), "query")
	if err != nil {
		return nil, err
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	p, err := s.calendar.GetCron(ctx, k)
	if err != nil {
		return nil, err
	}
	out = &schedulerv1.GetCronResponse{
		Owner: p.Owner, TenantId: p.TenantID.String(), Key: p.Name, CurrentRevision: p.Revision,
		Active: p.State == biz.Active, Expression: p.Expression, TimeZone: p.TimeZone, TzdbVersion: p.TZDBVersion,
		StartTime: timestamp(p.StartAt), NextFireTime: timestamp(p.NextAt), Fault: p.Fault,
		LastSeq: p.LastSeq, SettledSeq: p.SettledSeq,
	}
	switch p.State {
	case biz.Active:
		out.State = schedulerv1.CronState_CRON_STATE_ACTIVE
	case biz.Disabled:
		out.State = schedulerv1.CronState_CRON_STATE_DISABLED
	case biz.Blocked:
		out.State = schedulerv1.CronState_CRON_STATE_BLOCKED
	default:
		return nil, biz.ErrUnavailable
	}
	switch p.Policy {
	case biz.Skip:
		out.MisfirePolicy = schedulerv1.MisfirePolicy_MISFIRE_POLICY_SKIP
	case biz.Latest:
		out.MisfirePolicy = schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST
	}
	if snap := p.Pending; snap != nil {
		out.PendingId, out.PendingRevision = snap.ID.String(), snap.Revision
		out.PendingFireTime = timestamppb.New(snap.FireAt)
	}
	return out, nil
}

// ListCronOccurrences 读取签名游标绑定的已决终态页，缺号区间单独返回。
func (s *InternalService) ListCronOccurrences(ctx context.Context, req *schedulerv1.ListCronOccurrencesRequest) (
	out *schedulerv1.ListCronOccurrencesResponse, err error,
) {
	defer func() { s.observe("ListCronOccurrences", err, out.GetTruncated()) }()
	k, err := s.scope(ctx, req.GetTenantId(), req.GetKey(), "history")
	if err != nil {
		return nil, err
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	p, err := s.calendar.History(ctx, biz.CronQuery{
		CronKey: k, AfterSeq: req.GetAfterSeq(), PageSize: req.GetPageSize(), PageToken: req.GetPageToken(),
	})
	if err != nil {
		return nil, err
	}
	out = &schedulerv1.ListCronOccurrencesResponse{
		Owner: k.Owner, TenantId: k.TenantID.String(), Key: k.Name, ThroughSeq: p.ThroughSeq,
		Truncated: len(p.Missing) > 0, NextPageToken: p.NextToken,
	}
	for i := range p.Rows {
		out.Occurrences = append(out.Occurrences, occurrence(&p.Rows[i]))
	}
	for _, r := range p.Missing {
		out.MissingRanges = append(out.MissingRanges, &schedulerv1.MissingRange{StartSeq: r.Start, EndSeq: r.End})
	}
	return out, nil
}

func occurrence(o *biz.Occurrence) *schedulerv1.CronOccurrence {
	dst := &schedulerv1.CronOccurrence{
		Seq: o.Seq, CronRevision: o.Revision, TzdbVersion: o.TZDBVersion, DecidedTime: timestamppb.New(o.DecidedAt),
	}
	if o.Reason == "" {
		dst.Kind = schedulerv1.CronOccurrence_KIND_PUBLISHED
		dst.Detail = &schedulerv1.CronOccurrence_Published{Published: &schedulerv1.CronPublished{
			OccurrenceId: o.ID.String(), FireTime: timestamppb.New(o.FireAt),
			ScheduleTime:     timestamppb.New(o.ScheduledAt),
			PublishedTime:    timestamppb.New(o.PublishedAt),
			UtcOffsetSeconds: int32(o.Offset), //nolint:gosec // PG 已将 UTC 偏移限制在正负一天以内。
		}}
		return dst
	}
	gap := &schedulerv1.CronGap{FromTime: timestamppb.New(o.From), ToTime: timestamppb.New(o.To)}
	switch o.Reason {
	case biz.Skipped:
		gap.Reason = schedulerv1.CronGap_REASON_SKIPPED
	case biz.Coalesced:
		gap.Reason = schedulerv1.CronGap_REASON_COALESCED
	case biz.Expired:
		gap.Reason = schedulerv1.CronGap_REASON_EXPIRED
	case biz.GapReplaced:
		gap.Reason = schedulerv1.CronGap_REASON_REPLACED
	case biz.GapDisabled:
		gap.Reason = schedulerv1.CronGap_REASON_DISABLED
	}
	dst.Kind = schedulerv1.CronOccurrence_KIND_GAP
	dst.Detail = &schedulerv1.CronOccurrence_Gap{Gap: gap}
	return dst
}
