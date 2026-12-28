package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type archiveClient struct {
	datav1.InternalServiceClient
	req  *datav1.ListRuleExecutionRecordsRequest
	page *datav1.ListRuleExecutionRecordsResponse
	err  error
}

func (c *archiveClient) ListRuleExecutionRecords(
	ctx context.Context,
	r *datav1.ListRuleExecutionRecordsRequest,
	_ ...grpc.CallOption,
) (*datav1.ListRuleExecutionRecordsResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	_, token := principal.Token(ctx)
	_, deadline := ctx.Deadline()
	if token || len(md.Get(grpcx.HeaderPrincipal)) != 0 || !deadline {
		return nil, catalog.ErrDenied
	}
	c.req = r
	return c.page, c.err
}

func archiveRecord(at time.Time) *eventv1.RuleExecutionRecorded {
	return &eventv1.RuleExecutionRecorded{
		TenantId:    trialTenant,
		RuleId:      trialRule,
		RecordId:    idgen.NewString(),
		RecordTime:  timestamppb.New(at),
		ExecutionId: idgen.NewString(),
		BindingId:   idgen.NewString(),
		VersionId:   trialBase,
		Revision:    1,
		State:       eventv1.RuleExecutionRecorded_STATE_FAILED,
		InputMid:    idgen.NewString(),
		RootMid:     idgen.NewString(),
		Duration:    durationpb.New(8 * time.Millisecond),
		SourceKind:  eventv1.RuleExecutionRecorded_SOURCE_KIND_PROPERTY,
		DeviceId:    trialDevice,
		ActionCount: 2,
		FailedCount: 1,
		Reason:      "TIMEOUT",
	}
}

func TestArchiveBoundary(t *testing.T) {
	ctx, s, _, _ := trialService(t)
	ctx = metadata.AppendToOutgoingContext(principal.WithToken(ctx, "user-token"), grpcx.HeaderPrincipal, "user-token")
	at := s.Clock.Now()
	x := archiveRecord(at)
	c := &archiveClient{
		page: &datav1.ListRuleExecutionRecordsResponse{
			Records:       []*eventv1.RuleExecutionRecorded{x},
			NextPageToken: "opaque",
		},
	}
	s.Archive = c
	query := &rulev1.ListRuleExecutionRecordsRequest{
		Parent:    trialResource,
		StartTime: timestamppb.New(at),
		EndTime:   timestamppb.New(at.Add(time.Minute)),
		Filter: strings.Join(
			[]string{
				`version = "` + trialVersionPrefix + trialBase + `"`,
				`execution = "ruleExecutions/` + x.ExecutionId + `"`,
				`input_mid = "` + x.InputMid + `"`,
				`root_mid = "` + x.RootMid + `"`,
			},
			" AND ",
		),
	}
	got, err := s.ListRuleExecutionRecords(ctx, query)
	require.NoError(t, err)
	require.Len(t, got.GetRuleExecutionRecords(), 1)
	require.Equal(t, "opaque", got.NextPageToken)
	row := got.GetRuleExecutionRecords()[0]
	require.Equal(t, "FAILED", row.GetStatus())
	require.Equal(t, "PROPERTY", row.GetSourceKind())
	require.Equal(t, trialVersionPrefix+trialBase, row.GetVersion())
	require.Equal(t, x.GetExecutionId(), c.req.GetExecutionId())
	require.Equal(t, x.GetInputMid(), c.req.GetInputMid())
	require.Equal(t, x.GetRootMid(), c.req.GetRootMid())
	require.Equal(t, iamv1.DataScope_DATA_SCOPE_ALL, c.req.GetScope().GetDataScope())
	for _, change := range []func(*eventv1.RuleExecutionRecorded){
		func(v *eventv1.RuleExecutionRecorded) { v.TenantId = idgen.NewString() },
		func(v *eventv1.RuleExecutionRecorded) { v.RecordTime = timestamppb.New(at.Add(time.Minute)) },
		func(v *eventv1.RuleExecutionRecorded) { v.RecordTime = timestamppb.New(at.Add(time.Nanosecond)) },
		func(v *eventv1.RuleExecutionRecorded) { v.InputMid = idgen.NewString() },
		func(v *eventv1.RuleExecutionRecorded) { v.VersionId = idgen.NewString() },
		func(v *eventv1.RuleExecutionRecorded) { v.FailedCount = 3 },
		func(v *eventv1.RuleExecutionRecorded) { v.Reason = "包含正文" },
	} {
		v := proto.CloneOf(x)
		change(v)
		c.page.Records = []*eventv1.RuleExecutionRecorded{v}
		_, err = s.ListRuleExecutionRecords(ctx, query)
		require.ErrorIs(t, err, catalog.ErrIncomplete)
	}
	c.page.Records = []*eventv1.RuleExecutionRecorded{x, x}
	_, err = s.ListRuleExecutionRecords(ctx, query)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	c.page.Records = c.page.Records[:1]
	c.req.Scope.DataScope = iamv1.DataScope_DATA_SCOPE_SELF
	require.True(t, recordMatches(c.req, x))
	x.Restricted = true
	require.False(t, recordMatches(c.req, x))
	c.err = errors.New("unavailable")
	_, err = s.ListRuleExecutionRecords(ctx, query)
	require.ErrorIs(t, err, c.err)
	query.EndTime = timestamppb.New(at.Add(32 * 24 * time.Hour))
	_, err = s.archiveQuery(ctx, query)
	require.Error(t, err)
}

func TestTimelineFilters(t *testing.T) {
	fields := []string{"rule", "binding", "version", "create_time", "input_mid", "status", "object_id"}
	const start = `create_time >= "2026-12-25T01:00:00Z"`
	const end = `create_time < "2026-12-25T02:00:00Z"`
	const binding = `binding = "` + trialResource + `/bindings/` + trialBase + `"`
	q := workflow.Query{}
	require.NoError(
		t,
		narrow(
			&q,
			strings.Join(
				[]string{start, end, binding, `status = "FAILED"`, `object_id = "` + trialDevice + `"`},
				" AND ",
			),
			fields...),
	)
	require.Equal(t, time.Hour, q.End.Sub(q.Start))
	require.Equal(t, trialRule, q.RuleID)
	require.Equal(t, trialBase, q.BindingID)
	require.Equal(t, "FAILED", q.Status)
	require.Equal(t, trialDevice, q.ObjectID)
	for _, text := range []string{
		start + " AND " + start, end + " AND " + end, start + ` AND create_time < "2026-12-24T00:00:00Z"`,
		`create_time <= "2026-12-24T00:00:00Z"`, `create_time >= "yesterday"`, `input_mid = "x"`,
		binding + ` AND rule = "rules/` + trialCandidate + `"`, `status != "UNKNOWN"`, `unexpected = "x"`,
	} {
		require.Error(t, narrow(new(workflow.Query), text, fields...), text)
	}
}
