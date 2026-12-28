package service

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func archiveFilter(r *datav1.ListRuleExecutionRecordsRequest) (archive.Filter, error) {
	var f archive.Filter
	var err error
	f.RuleID, err = internalID(r.GetRuleId(), false)
	if err != nil {
		return f, err
	}
	for _, k := range []struct {
		raw string
		out *uuid.UUID
	}{
		{r.GetExecutionId(), &f.ExecutionID},
		{r.GetVersionId(), &f.VersionID},
		{r.GetInputMid(), &f.InputMID},
		{r.GetRootMid(), &f.RootMID},
	} {
		*k.out, err = internalID(k.raw, true)
		if err != nil {
			return f, err
		}
	}
	return f, nil
}

// ListRuleExecutionRecords 在当前设备权限内分页查询指定规则的执行证据。
func (s *InternalService) ListRuleExecutionRecords(ctx context.Context, r *datav1.ListRuleExecutionRecordsRequest) (
	*datav1.ListRuleExecutionRecordsResponse, error,
) {
	return s.run(ctx, "rule_execution", r.GetTenantId(), 4*time.Second,
		func(ctx context.Context, tenant uuid.UUID) (*datav1.ListRuleExecutionRecordsResponse, error) {
			actor, err := internalActor(tenant, r.GetScope(), r.GetExpectedOrgTreeVersion())
			if err != nil {
				return nil, err
			}
			filter, err := archiveFilter(r)
			if err != nil {
				return nil, err
			}
			hash := archiveHash(r)
			page, err := s.pager.resolve(r, hash)
			if err != nil {
				return nil, err
			}
			got, err := s.Archive.List(ctx, actor, filter, page)
			if err != nil {
				return nil, err
			}
			out := &datav1.ListRuleExecutionRecordsResponse{
				Records: make([]*eventv1.RuleExecutionRecorded, len(got.Items)),
			}
			for i := range got.Items {
				item, err := recordProto(tenant, filter.RuleID, &got.Items[i])
				if err != nil {
					return nil, err
				}
				out.Records[i] = item
			}
			out.NextPageToken, err = s.pager.next(got.Next, hash)
			return out, err
		})
}

func optionalID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

func recordProto(tenant, rule uuid.UUID, x *archive.Record) (*eventv1.RuleExecutionRecorded, error) {
	state := eventv1.RuleExecutionRecorded_State_value["STATE_"+strings.ToUpper(x.State)]
	source := eventv1.RuleExecutionRecorded_SourceKind_value["SOURCE_KIND_"+strings.ToUpper(x.Source)]
	if state == 0 || source == 0 {
		return nil, biz.ErrUnavailable
	}
	return &eventv1.RuleExecutionRecorded{
		TenantId: tenant.String(), RuleId: rule.String(), RecordId: x.MID.String(), RecordTime: queryTime(x.TS),
		ExecutionId: x.ExecutionID.String(), BindingId: x.BindingID.String(), VersionId: x.VersionID.String(),
		InputMid: x.InputMID.String(), RootMid: x.RootMID.String(), CausationMid: optionalID(x.CausationMID),
		DeviceId: optionalID(x.DeviceID), ActionId: optionalID(x.ActionID),
		State:      eventv1.RuleExecutionRecorded_State(state),
		SourceKind: eventv1.RuleExecutionRecorded_SourceKind(source), Hop: x.Hop, Revision: x.Revision,
		Duration: millis(x.DurationMS), ActionCount: x.ActionCount, FailedCount: x.FailedCount,
		NodeId: x.Node, Reason: x.Reason, Restricted: x.Restricted,
	}, nil
}

// BatchCheckRuleExecutionRecords 只返回批内检查号及固定枚举，不接受任意范围或业务过滤条件。
func (s *InternalService) BatchCheckRuleExecutionRecords(ctx context.Context,
	r *datav1.BatchCheckRuleExecutionRecordsRequest,
) (*datav1.BatchCheckRuleExecutionRecordsResponse, error) {
	return s.run(ctx, "rule_execution", r.GetTenantId(), 2*time.Second,
		func(ctx context.Context, tenant uuid.UUID) (*datav1.BatchCheckRuleExecutionRecordsResponse, error) {
			if _, err := requestID(r.GetRequestId()); err != nil {
				return nil, err
			}
			rule, err := internalID(r.GetRuleId(), false)
			if err != nil {
				return nil, err
			}
			items := make([]archive.CheckID, len(r.GetRecords()))
			for i, x := range r.GetRecords() {
				id, err := internalID(x.GetRecordId(), false)
				if err != nil {
					return nil, err
				}
				items[i] = archive.CheckID{ID: x.GetCheckId(), Digest: archive.Digest{
					SHA256: x.GetExpectedDigest(),
					Cursor: query.Cursor{MID: id, TS: x.GetRecordTime().AsTime()},
				}}
			}
			status, err := s.Archive.Check(ctx, tenant, rule, items)
			if err != nil {
				return nil, err
			}
			out := &datav1.BatchCheckRuleExecutionRecordsResponse{
				Results: make([]*datav1.RuleExecutionCheckResult, len(status)),
			}
			for i, v := range status {
				out.Results[i] = &datav1.RuleExecutionCheckResult{CheckId: items[i].ID, Status: datav1.ArchiveStatus(v)}
			}
			return out, nil
		})
}
