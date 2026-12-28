package service

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
)

func aggregateRequest(tenant uuid.UUID, r *datav1.QueryRuleAggregateRequest) (ruleagg.Request, error) {
	a, err := internalActor(tenant, r.GetScope(), r.GetExpectedOrgTreeVersion())
	if err != nil {
		return ruleagg.Request{}, err
	}
	var out ruleagg.Request
	out.TenantID, out.Scope = tenant, a.Scope
	out.Start, out.End = r.GetWindowStart().AsTime(), r.GetWindowEnd().AsTime()
	out.Correction, out.Function = r.GetCorrection(), query.Function(r.GetFunction())
	out.Path, out.ModelVersion = r.GetPropertyPath(), r.GetExpectedModelVersion()
	out.RequestID, err = requestID(r.GetRequestId())
	if err != nil {
		return out, err
	}
	for _, id := range []struct {
		raw string
		dst *uuid.UUID
	}{
		{r.GetBindingId(), &out.BindingID},
		{r.GetVersionId(), &out.VersionID},
		{r.GetOccurrenceId(), &out.OccurrenceID},
		{r.GetReadId(), &out.ReadID},
		{r.GetProductId(), &out.ProductID},
	} {
		*id.dst, err = internalID(id.raw, false)
		if err != nil {
			return out, err
		}
	}
	out.Devices = make([]uuid.UUID, len(r.GetDeviceIds()))
	for i, raw := range r.GetDeviceIds() {
		out.Devices[i], err = internalID(raw, false)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

// QueryRuleAggregate 在原读取轮次内恢复或完成一批设备的周期聚合。
func (s *InternalService) QueryRuleAggregate(ctx context.Context, r *datav1.QueryRuleAggregateRequest) (
	*datav1.QueryRuleAggregateResponse, error,
) {
	return s.run(ctx, "rule_aggregate", r.GetTenantId(), 4*time.Second,
		func(ctx context.Context, tenant uuid.UUID) (*datav1.QueryRuleAggregateResponse, error) {
			req, err := aggregateRequest(tenant, r)
			if err != nil {
				return nil, err
			}
			results, err := s.Aggregate.Aggregate(ctx, req)
			if err != nil {
				return nil, err
			}
			out := &datav1.QueryRuleAggregateResponse{
				ReadId: req.ReadID.String(), OccurrenceId: req.OccurrenceID.String(),
				WindowStart: timestamppb.New(req.Start), WindowEnd: timestamppb.New(req.End),
				QueryTime: timestamppb.New(s.Base.data.Clock.Now().UTC().Truncate(time.Millisecond)),
				Results:   make([]*datav1.RuleAggregateResult, len(results)),
			}
			for i, x := range results {
				quality := datav1.RuleAggregateQuality_RULE_AGGREGATE_QUALITY_OK
				if x.Count == 0 {
					quality = datav1.RuleAggregateQuality_RULE_AGGREGATE_QUALITY_EMPTY
				}
				out.Results[i] = &datav1.RuleAggregateResult{
					DeviceId: x.DeviceID.String(), SampleCount: x.Count,
					Quality: quality, Value: propertyValue(x.Value),
				}
			}
			return out, nil
		})
}
