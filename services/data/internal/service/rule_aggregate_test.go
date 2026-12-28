package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
)

type aggregateRPC struct {
	*analyticsRPC
	empty bool
}

func (f *aggregateRPC) Pin(_ context.Context, r coverage.Read) (coverage.Boundary, error) {
	if r.TenantID != f.tenant || r.ReadID == uuid.Nil {
		return coverage.Boundary{}, biz.ErrPermissionDenied
	}
	return coverage.Boundary{Epoch: f.generation, CheckpointID: f.conn, Uplink: []int64{7}}, nil
}
func (f *aggregateRPC) RecordGap(context.Context, coverage.Incident) error { return nil }
func (f *aggregateRPC) Acquire(_ context.Context, id *ruleagg.Identity) (ruleagg.Lease, error) {
	return ruleagg.Lease{Identity: *id, ID: idgen.New(), Version: 1}, nil
}
func (f *aggregateRPC) Prepare(context.Context, *ruleagg.Lease) error { return nil }
func (f *aggregateRPC) Save(_ context.Context, _ *ruleagg.Lease, _ ruleagg.Ref, complete bool) error {
	if !complete {
		return biz.ErrUnavailable
	}
	return nil
}

func (f *aggregateRPC) Counts(ctx context.Context, r ruleagg.MirrorRead, _ query.Pending) (map[uuid.UUID]int64, error) {
	if query.WorkloadFrom(ctx) != query.RuleAggregate || r.Upper[0] != 7 {
		return nil, biz.ErrPermissionDenied
	}
	if f.empty {
		return nil, nil
	}
	return map[uuid.UUID]int64{f.device: 1}, nil
}

func (f *aggregateRPC) Candidates(_ context.Context, _ ruleagg.MirrorRead, _ query.Pending) ([]ruleagg.Candidate, error) {
	return []ruleagg.Candidate{{
		Cursor: query.Cursor{MID: f.mid, TS: f.ts}, DeviceID: f.device, Value: 2.5, Received: f.ts, Sequence: 6,
	}}, nil
}

func TestAggregateWindowRPC(t *testing.T) {
	base, _ := newAnalysisTest(t)
	f := &aggregateRPC{analyticsRPC: base}
	svc, err := NewInternalService(f.s, archive.Service{})
	require.NoError(t, err)
	svc.Aggregate = &ruleagg.Service{Query: f.s.data, Store: f, Ledger: f, Evidence: f}
	ctx := ruleContext(t.Context())
	r := &datav1.QueryRuleAggregateRequest{
		TenantId: f.tenant.String(), BindingId: f.conn.String(), VersionId: idgen.NewString(),
		OccurrenceId: idgen.NewString(), ReadId: idgen.NewString(), RequestId: uuid.NewString(),
		ProductId: f.product.String(), DeviceIds: []string{f.device.String()}, PropertyPath: "Temp",
		Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL}, ExpectedModelVersion: 1,
		Function:    datav1.AggregateFunction_AGGREGATE_FUNCTION_AVG,
		WindowStart: timestamppb.New(f.ts), WindowEnd: timestamppb.New(f.ts.Add(time.Minute)),
	}
	out, err := svc.QueryRuleAggregate(ctx, r)
	require.NoError(t, err)
	require.Equal(t, r.ReadId, out.ReadId)
	require.Len(t, out.Results, 1)
	require.Equal(t, 2.5, out.Results[0].GetValue().GetDoubleValue())
	f.empty = true
	out, err = svc.QueryRuleAggregate(ctx, r)
	require.NoError(t, err)
	require.Equal(t, datav1.RuleAggregateQuality_RULE_AGGREGATE_QUALITY_EMPTY, out.Results[0].Quality)
	for _, modify := range []func(*datav1.QueryRuleAggregateRequest){
		func(q *datav1.QueryRuleAggregateRequest) { q.Scope = nil },
		func(q *datav1.QueryRuleAggregateRequest) { q.BindingId = "bad" },
		func(q *datav1.QueryRuleAggregateRequest) { q.RequestId = f.mid.String() },
		func(q *datav1.QueryRuleAggregateRequest) { q.DeviceIds[0] = "bad" },
		func(q *datav1.QueryRuleAggregateRequest) { q.ExpectedModelVersion = 0 },
	} {
		q := proto.CloneOf(r)
		modify(q)
		_, err = svc.QueryRuleAggregate(ctx, q)
		require.Error(t, err)
	}
}
