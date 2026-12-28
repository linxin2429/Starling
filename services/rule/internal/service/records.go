package service

import (
	"context"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/metadata"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func archived(v *eventv1.RuleExecutionRecorded) *rulev1.RuleExecutionRecord {
	return &rulev1.RuleExecutionRecord{
		Name: ruleName(
			v.GetRuleId(),
		) + "/executionRecords/" + v.GetRecordId(),
		Execution: resource("ruleExecutions", v.GetExecutionId()),
		Rule: ruleName(
			v.GetRuleId(),
		),
		Binding:      bindingName(v.GetRuleId(), v.GetBindingId()),
		Version:      versionName(v.GetRuleId(), v.GetVersionId()),
		Revision:     v.GetRevision(),
		InputMid:     v.GetInputMid(),
		RootMid:      v.GetRootMid(),
		CausationMid: v.GetCausationMid(),
		Hop:          v.GetHop(),
		SourceKind: strings.TrimPrefix(
			v.GetSourceKind().String(),
			"SOURCE_KIND_",
		),
		Status:      strings.TrimPrefix(v.GetState().String(), "STATE_"),
		Reason:      v.GetReason(),
		ActionCount: count(v.GetActionCount()),
		FailedCount: count(v.GetFailedCount()),
		Restricted:  v.GetRestricted(),
		RecordTime:  v.GetRecordTime(),
	}
}

func (s *Service) archiveQuery(
	ctx context.Context,
	in *rulev1.ListRuleExecutionRecordsRequest,
) (*datav1.ListRuleExecutionRecordsRequest, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	id, err := root(in.GetParent(), "rules")
	if err != nil {
		return nil, err
	}
	if _, err := s.Catalog.GetRule(ctx, a, id); err != nil {
		return nil, err
	}
	q := workflow.Query{RuleID: id}
	if err := narrow(&q, in.GetFilter(), "version", "input_mid", "root_mid", "execution"); err != nil {
		return nil, err
	}
	start, end := in.GetStartTime(), in.GetEndTime()
	if start.CheckValid() != nil || end.CheckValid() != nil || start.GetNanos()%1e6 != 0 || end.GetNanos()%1e6 != 0 ||
		!start.AsTime().Before(end.AsTime()) || end.AsTime().Sub(start.AsTime()) > 31*24*time.Hour {
		return nil, errorx.InvalidField("start_time", "归档查询需要毫秒精度且不超过 31 天的半开时间区间")
	}
	return &datav1.ListRuleExecutionRecordsRequest{
		TenantId: a.TenantID,
		RuleId:   id,
		Scope: &devicev1.TargetScope{
			DataScope:     iamv1.DataScope(a.Scope),
			DepartmentIds: a.Departments,
			Creator:       a.Creator,
		},
		ExpectedOrgTreeVersion: a.OrgTreeVersion,
		StartTime:              start,
		EndTime:                end,
		InputMid:               q.InputMID,
		RootMid:                q.RootMID,
		VersionId:              q.VersionID,
		ExecutionId:            q.ExecutionID,
		PageSize:               in.GetPageSize(),
		PageToken:              in.GetPageToken(),
	}, nil
}

// ListRuleExecutionRecords 向归档端显式传递当前可见范围与签名游标，返回前再验证租户和资源关联。
func (s *Service) ListRuleExecutionRecords(
	ctx context.Context,
	in *rulev1.ListRuleExecutionRecordsRequest,
) (*rulev1.ListRuleExecutionRecordsResponse, error) {
	q, err := s.archiveQuery(ctx, in)
	if err != nil {
		return nil, err
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		md.Delete(grpcx.HeaderPrincipal)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	ctx, cancel := context.WithTimeout(principal.WithToken(ctx, ""), 3*time.Second)
	defer cancel()
	page, err := s.Archive.ListRuleExecutionRecords(ctx, q)
	if err != nil {
		return nil, err
	}
	if !validArchivePage(q, page) {
		return nil, catalog.ErrIncomplete
	}
	return &rulev1.ListRuleExecutionRecordsResponse{
		RuleExecutionRecords: convert(page.GetRecords(), archived), NextPageToken: page.GetNextPageToken(),
	}, nil
}

func validArchivePage(q *datav1.ListRuleExecutionRecordsRequest, page *datav1.ListRuleExecutionRecordsResponse) bool {
	n := int(q.GetPageSize())
	if n == 0 {
		n = 50
	}
	if page == nil || len(page.GetRecords()) > min(100, n) ||
		page.GetNextPageToken() != "" && page.GetNextPageToken() == q.GetPageToken() {
		return false
	}
	ids := make(map[string]bool, len(page.GetRecords()))
	for _, v := range page.GetRecords() {
		if !recordMatches(q, v) || ids[v.GetRecordId()] {
			return false
		}
		ids[v.GetRecordId()] = true
	}
	return true
}

func recordMatches(q *datav1.ListRuleExecutionRecordsRequest, v *eventv1.RuleExecutionRecorded) bool {
	if v == nil || v.GetTenantId() != q.GetTenantId() || v.GetRuleId() != q.GetRuleId() ||
		v.GetRecordTime().GetNanos()%1e6 != 0 || protovalidate.Validate(v) != nil {
		return false
	}
	if q.GetScope().GetDataScope() != iamv1.DataScope_DATA_SCOPE_ALL &&
		(v.GetRestricted() || !validID(v.GetDeviceId())) {
		return false
	}
	return recordFilter(q, v)
}

func recordFilter(q *datav1.ListRuleExecutionRecordsRequest, v *eventv1.RuleExecutionRecorded) bool {
	at := v.GetRecordTime().AsTime()
	return !at.Before(q.GetStartTime().AsTime()) && at.Before(q.GetEndTime().AsTime()) &&
		(q.GetVersionId() == "" || q.GetVersionId() == v.GetVersionId()) &&
		(q.GetInputMid() == "" || q.GetInputMid() == v.GetInputMid()) &&
		(q.GetRootMid() == "" || q.GetRootMid() == v.GetRootMid()) &&
		(q.GetExecutionId() == "" || q.GetExecutionId() == v.GetExecutionId())
}
