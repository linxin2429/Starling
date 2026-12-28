package workflow

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

// Scheduler 作为规则服务的固定 owner 登记和核实计划，所有取消均携带上界。
type Scheduler struct {
	Client schedulerv1.InternalServiceClient
}

// Timers 保持批内顺序，过期登记仍使用原计划时刻。
func (s Scheduler) Timers(ctx context.Context, ws []wf.Wake, cancel bool) ([]wf.TimerProof, error) {
	if len(ws) < 1 || len(ws) > 500 {
		return nil, corrupt()
	}
	ps := make([]wf.TimerProof, len(ws))
	if cancel {
		req := &schedulerv1.CancelTimersRequest{}
		for i := range ws {
			w := &ws[i]
			req.Timers = append(req.Timers, &schedulerv1.TimerRef{
				TenantId: w.TenantID, Kind: w.Kind, Key: w.ID, MaxVersion: &w.Generation,
			})
		}
		res, err := s.Client.CancelTimers(ctx, req)
		if err != nil {
			return nil, err
		}
		if len(res.GetResults()) != len(ws) {
			return nil, corrupt()
		}
		for i, v := range res.GetResults() {
			ps[i] = wf.TimerProof{
				Generation: v.GetCurrentVersion(),
				Status:     strings.TrimPrefix(v.GetOutcome().String(), "OUTCOME_"),
			}
		}
		return ps, nil
	}
	req := &schedulerv1.ScheduleTimersRequest{}
	for i := range ws {
		w := &ws[i]
		req.Timers = append(req.Timers, &schedulerv1.TimerSpec{
			TenantId: w.TenantID, Kind: w.Kind, Key: w.ID, Version: w.Generation,
			FireTime: timestamppb.New(w.FireAt), Payload: w.Payload,
		})
	}
	res, err := s.Client.ScheduleTimers(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(res.GetResults()) != len(ws) {
		return nil, corrupt()
	}
	for i, v := range res.GetResults() {
		ps[i] = wf.TimerProof{
			FireID: v.GetFireId(), Generation: v.GetCurrentVersion(),
			Status: strings.TrimPrefix(v.GetOutcome().String(), "OUTCOME_"),
		}
	}
	return ps, nil
}

// Timer 获取当前最高代的正式证明。不同代、键或摘要由业务层按原等待决定是否阻断。
func (s Scheduler) Timer(ctx context.Context, w wf.Wake) (wf.TimerProof, error) {
	res, err := s.Client.GetTimer(ctx, &schedulerv1.GetTimerRequest{TenantId: w.TenantID, Kind: w.Kind, Key: w.ID})
	if err != nil {
		return wf.TimerProof{}, err
	}
	if res.GetOwner() != "rule" || res.GetTenantId() != w.TenantID || res.GetKind() != w.Kind || res.GetKey() != w.ID ||
		res.GetCurrentVersion() < 1 {
		return wf.TimerProof{}, corrupt()
	}
	if res.GetState() == schedulerv1.TimerState_TIMER_STATE_CANCELED {
		if res.GetFireTime() != nil || res.GetFireId() != "" || len(res.GetPayloadDigest()) > 0 {
			return wf.TimerProof{}, corrupt()
		}
		return wf.TimerProof{
			TenantID: w.TenantID, Kind: w.Kind, ID: w.ID, Generation: res.GetCurrentVersion(),
			Status: "CANCELED",
		}, nil
	}
	if len(res.GetPayloadDigest()) != sha256.Size {
		return wf.TimerProof{}, corrupt()
	}
	return wf.TimerProof{
		TenantID: res.GetTenantId(), Kind: res.GetKind(), ID: res.GetKey(), Generation: res.GetCurrentVersion(),
		Status: strings.TrimPrefix(res.GetState().String(), "TIMER_STATE_"), FireID: res.GetFireId(),
		FireAt: wire.Optional(res.GetFireTime()), PayloadDigest: [32]byte(res.GetPayloadDigest()),
	}, nil
}

// Install 在实际切换点之后登记或按修订上界停用，不可提前覆盖旧计划。
func (s Scheduler) Install(ctx context.Context, c wf.Cron) (time.Time, error) {
	if !c.Enabled {
		v, err := s.Client.DisableCron(ctx, &schedulerv1.DisableCronRequest{
			TenantId: c.TenantID, Key: c.ID, MaxRevision: c.Revision, RequestId: c.RequestID,
		})
		if err != nil {
			return time.Time{}, err
		}
		if v.GetActive() || v.GetCurrentRevision() > c.Revision {
			return time.Time{}, wf.Conflict()
		}
		return time.Time{}, nil
	}
	spec := c.Trigger.Cron
	policy := schedulerv1.MisfirePolicy_value["MISFIRE_POLICY_"+spec.MisfirePolicy]
	v, err := s.Client.UpsertCron(ctx, &schedulerv1.UpsertCronRequest{
		TenantId: c.TenantID, Key: c.ID, Revision: c.Revision, StartTime: timestamppb.New(c.Start),
		Expression: spec.Expression, TimeZone: spec.TimeZone, TzdbVersion: spec.TZDBVersion,
		MisfirePolicy: schedulerv1.MisfirePolicy(policy), Payload: c.Payload, RequestId: c.RequestID,
	})
	if err != nil {
		return time.Time{}, err
	}
	if v.GetCurrentRevision() != c.Revision || !v.GetActive() {
		return time.Time{}, wf.Conflict()
	}
	return wire.Optional(v.GetNextFireTime()), nil
}

// Occurrences 检查计划投影和权威流水的身份，缺失范围必须保留为阻断证据。
func (s Scheduler) Occurrences(ctx context.Context, c wf.Cron) (wf.CronPage, error) {
	var page wf.CronPage
	state, err := s.Client.GetCron(ctx, &schedulerv1.GetCronRequest{TenantId: c.TenantID, Key: c.ID})
	if err != nil {
		return page, err
	}
	if state.GetTenantId() != c.TenantID || state.GetOwner() != "rule" || state.GetKey() != c.ID ||
		state.GetCurrentRevision() != c.Revision || state.GetActive() != c.Enabled {
		return page, wf.Conflict()
	}
	page.Next = wire.Optional(state.GetNextFireTime())
	if state.GetSettledSeq() < c.Sequence || state.GetState() == schedulerv1.CronState_CRON_STATE_BLOCKED {
		page.Missing = true
		return page, nil
	}
	if state.GetSettledSeq() == c.Sequence {
		page.Through = c.Sequence
		return page, nil
	}
	return s.list(ctx, c, page)
}

func addOccurrences(page *wf.CronPage, resp *schedulerv1.ListCronOccurrencesResponse) error {
	for _, item := range resp.GetOccurrences() {
		v, err := cronEvent(item)
		if err != nil {
			return err
		}
		page.Events = append(page.Events, v)
	}
	return nil
}

func sameCron(resp *schedulerv1.ListCronOccurrencesResponse, c wf.Cron) bool {
	return resp.GetTenantId() == c.TenantID && resp.GetOwner() == "rule" && resp.GetKey() == c.ID
}

func (s Scheduler) list(ctx context.Context, c wf.Cron, page wf.CronPage) (wf.CronPage, error) {
	req := &schedulerv1.ListCronOccurrencesRequest{TenantId: c.TenantID, Key: c.ID, AfterSeq: c.Sequence, PageSize: 128}
	for {
		resp, err := s.Client.ListCronOccurrences(ctx, req)
		if err != nil {
			return page, err
		}
		if !sameCron(resp, c) ||
			req.GetPageToken() != "" && resp.GetThroughSeq() != page.Through {
			return page, corrupt()
		}
		page.Through = resp.GetThroughSeq()
		if resp.GetTruncated() || len(resp.GetMissingRanges()) > 0 {
			page.Missing = true
			return page, nil
		}
		if err := addOccurrences(&page, resp); err != nil {
			return page, err
		}
		if resp.GetNextPageToken() == "" || len(page.Events) >= 256 {
			break
		}
		if req.GetPageToken() == resp.GetNextPageToken() || len(resp.GetOccurrences()) == 0 {
			return page, corrupt()
		}
		req.PageToken = resp.GetNextPageToken()
	}
	return page, nil
}

func cronEvent(v *schedulerv1.CronOccurrence) (wf.CronEvent, error) {
	e := wf.CronEvent{Sequence: v.GetSeq(), Revision: v.GetCronRevision()}
	switch v.GetKind() {
	case schedulerv1.CronOccurrence_KIND_PUBLISHED:
		p := v.GetPublished()
		if !p.GetPublishedTime().IsValid() || !p.GetScheduleTime().IsValid() {
			return e, corrupt()
		}
		e.ID, e.FireAt = p.GetOccurrenceId(), wire.Optional(p.GetFireTime())
	case schedulerv1.CronOccurrence_KIND_GAP:
		g := v.GetGap()
		if g.GetReason() == schedulerv1.CronGap_REASON_UNSPECIFIED {
			return e, corrupt()
		}
		e.Reason = strings.TrimPrefix(g.GetReason().String(), "REASON_")
		e.GapStart, e.GapEnd = wire.Optional(g.GetFromTime()), wire.Optional(g.GetToTime())
	default:
		return e, corrupt()
	}
	return e, nil
}
