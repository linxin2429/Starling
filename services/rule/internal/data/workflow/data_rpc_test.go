package workflow

import (
	"context"
	"strings"
	"testing"
	"time"
	"uuid"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	data "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type dataClient struct {
	data.InternalServiceClient
	query  *data.QueryRuleAggregateRequest
	result *data.QueryRuleAggregateResponse
}

func (c *dataClient) QueryRuleAggregate(
	_ context.Context, r *data.QueryRuleAggregateRequest, _ ...grpc.CallOption,
) (*data.QueryRuleAggregateResponse, error) {
	c.query = r
	return c.result, protovalidate.Validate(r)
}

func (c *dataClient) BatchCheckRuleExecutionRecords(
	_ context.Context, r *data.BatchCheckRuleExecutionRecordsRequest, _ ...grpc.CallOption,
) (*data.BatchCheckRuleExecutionRecordsResponse, error) {
	return &data.BatchCheckRuleExecutionRecordsResponse{Results: []*data.RuleExecutionCheckResult{{
		CheckId: 1, Status: data.ArchiveStatus_ARCHIVE_STATUS_MATCH,
	}}}, protovalidate.Validate(r)
}

func TestAggregateContract(t *testing.T) {
	ctx := t.Context()
	o := wf.Occurrence{
		TenantID: testID(), ID: testID(), ReadID: testID(), RequestID: uuid.NewV4().String(),
		Start: baseTime().Add(-time.Hour), End: baseTime(), Devices: []string{testID()},
		ScheduleSpec: wf.ScheduleSpec{
			BindingID: testID(), VersionID: testID(), ModelVersion: 2, ProductID: testID(),
			Grant:   wf.Grant{DataScope: 1, OrgTreeVersion: 3},
			Trigger: re.Trigger{Kind: re.Aggregate, Aggregate: re.AggregateSpec{PropertyID: "temp", Function: "MAX"}},
		},
	}
	v := &data.RuleAggregateResult{
		DeviceId: o.Devices[0], SampleCount: 3,
		Quality: data.RuleAggregateQuality_RULE_AGGREGATE_QUALITY_OK,
		Value:   &data.PropertyValue{Value: &data.PropertyValue_IntValue{IntValue: 7}},
	}
	c := &dataClient{result: &data.QueryRuleAggregateResponse{
		OccurrenceId: o.ID, ReadId: o.ReadID, WindowStart: timestamppb.New(o.Start), WindowEnd: timestamppb.New(o.End),
		QueryTime: timestamppb.New(o.End), Results: []*data.RuleAggregateResult{v},
	}}

	remote := &Remote{Data: c}
	got, err := remote.Read(ctx, o)
	require.NoError(t, err)
	require.Equal(t, int64(7), got[0].Value.Int)
	require.Equal(t, data.AggregateFunction_AGGREGATE_FUNCTION_MAX, c.query.Function)
	o.Correction = true
	o.Initiator = wf.Grant{DataScope: 1, OrgTreeVersion: 9}
	v.Value = &data.PropertyValue{Value: &data.PropertyValue_DoubleValue{DoubleValue: 2.5}}
	got, err = remote.Read(ctx, o)
	require.NoError(t, err)
	require.Equal(t, int64(9), c.query.ExpectedOrgTreeVersion)
	require.Equal(t, re.Double, got[0].Value.Type)
	v.Quality = data.RuleAggregateQuality_RULE_AGGREGATE_QUALITY_EMPTY
	_, err = remote.Read(ctx, o)
	require.Error(t, err)
	v.SampleCount = 0
	v.Value = nil
	got, err = remote.Read(ctx, o)
	require.NoError(t, err)
	require.Equal(t, "EMPTY", got[0].Quality)
	v.DeviceId = testID()
	_, err = remote.Read(ctx, o)
	require.Error(t, err)
	c.result.ReadId = testID()
	_, err = remote.Read(ctx, o)
	require.Error(t, err)
}

func TestArchiveContract(t *testing.T) {
	ctx := t.Context()
	remote := &Remote{Data: &dataClient{}}
	row := wf.ArchiveRecord{
		TenantID: testID(), RuleID: testID(), ID: testID(), RecordAt: baseTime(),
		Digest: strings.Repeat("a", 64),
	}
	got, err := remote.Check(ctx, []wf.ArchiveRecord{row})
	require.NoError(t, err)
	require.Equal(t, []wf.CheckResult{{ID: 1, Status: wf.Match}}, got)
	other := row
	other.RecordAt = row.RecordAt.Add(24 * time.Hour)
	_, err = remote.Check(ctx, []wf.ArchiveRecord{row, other})
	require.Error(t, err)
	require.Error(t, remote.Send(ctx, &wf.Replay{ArchiveRecord: row}))
}
