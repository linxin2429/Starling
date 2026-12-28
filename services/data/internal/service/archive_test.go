package service

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type archiveRPC struct {
	*queryStorage
	svc     *InternalService
	rule    uuid.UUID
	request *datav1.ListRuleExecutionRecordsRequest
}

func ruleContext(ctx context.Context) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeService, ID: "rule", IssuedBy: "rule"})
}

func setupArchive(t *testing.T) *archiveRPC {
	t.Helper()
	q, _ := newQueryRPC(t)
	f := &archiveRPC{queryStorage: q, rule: idgen.New()}
	svc, err := NewInternalService(q.s, archive.Service{
		Store: f, Query: q.s.data,
		Proof: func(context.Context) (archive.Proof, error) {
			return archive.Proof{TrustedFrom: q.ts.Add(-24 * time.Hour), Revision: 1}, nil
		},
	})
	require.NoError(t, err)
	f.svc = svc
	f.request = &datav1.ListRuleExecutionRecordsRequest{
		TenantId: q.tenant.String(), RuleId: f.rule.String(), StartTime: timestamppb.New(q.ts), EndTime: timestamppb.New(q.ts.Add(time.Hour)),
		Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL}, PageSize: 1,
	}
	return f
}

func (f *archiveRPC) Records(_ context.Context, r archive.Read, _ query.Pending) ([]archive.Record, error) {
	if r.TenantID != f.tenant || r.RuleID != f.rule {
		return nil, biz.ErrPermissionDenied
	}
	row := archive.Record{
		Cursor: query.Cursor{TS: f.ts.Add(time.Second), MID: f.mid}, ExecutionID: f.device,
		BindingID: f.product, VersionID: f.other, InputMID: f.mid, RootMID: f.mid, State: "succeeded", Source: "manual", Revision: 1,
	}
	second := row
	second.TS, second.MID, second.ActionID = f.ts, f.conn, f.product
	if r.After.TS.IsZero() {
		return []archive.Record{row, second}, nil
	}
	if r.After != row.Cursor {
		return nil, biz.ErrUnavailable
	}
	return []archive.Record{second}, nil
}

func (f *archiveRPC) Digests(ctx context.Context, r archive.DigestRead, _ query.Pending) ([]archive.Digest, error) {
	if r.TenantID != f.tenant || r.RuleID != f.rule || query.WorkloadFrom(ctx) != query.ArchiveCheck {
		return nil, biz.ErrPermissionDenied
	}
	return []archive.Digest{{Cursor: query.Cursor{MID: f.mid, TS: f.ts}, SHA256: strings.Repeat("a", 64)}}, nil
}

func TestArchiveCursorScopeAndRotation(t *testing.T) {
	f := setupArchive(t)
	ctx := ruleContext(t.Context())
	first, err := f.svc.ListRuleExecutionRecords(ctx, f.request)
	require.NoError(t, err)
	require.Len(t, first.Records, 1)
	require.Equal(t, f.mid.String(), first.Records[0].RecordId)
	require.Empty(t, first.Records[0].ActionId)
	require.NotEmpty(t, first.NextPageToken)
	hash := archiveHash(f.request)
	pos, err := f.svc.pager.codec.Resolve(pagination.Request{PageToken: first.NextPageToken}, hash)
	require.NoError(t, err)
	require.Len(t, pos.Keyset, 1)
	data, err := base64.RawURLEncoding.DecodeString(pos.Keyset[0])
	require.NoError(t, err)
	require.NotContains(t, string(data), f.mid.String())
	f.request.PageToken = first.NextPageToken
	next, err := newArchivePager(QueryOptions{Key: strings.Repeat("q", 32), PreviousKey: f.s.options.Key})
	require.NoError(t, err)
	f.svc.pager = next
	second, err := f.svc.ListRuleExecutionRecords(ctx, f.request)
	require.NoError(t, err)
	require.Len(t, second.Records, 1)
	require.Equal(t, f.conn.String(), second.Records[0].RecordId)
	require.Equal(t, f.product.String(), second.Records[0].ActionId)
	require.Empty(t, second.NextPageToken)
	for _, modify := range []func(*datav1.ListRuleExecutionRecordsRequest){
		func(q *datav1.ListRuleExecutionRecordsRequest) { q.TenantId = idgen.NewString() },
		func(q *datav1.ListRuleExecutionRecordsRequest) { q.RuleId = idgen.NewString() },
		func(q *datav1.ListRuleExecutionRecordsRequest) { q.ExpectedOrgTreeVersion++ },
		func(q *datav1.ListRuleExecutionRecordsRequest) { q.InputMid = idgen.NewString() },
		func(q *datav1.ListRuleExecutionRecordsRequest) { q.Scope.Creator = "user:" + idgen.NewString() },
	} {
		q := proto.CloneOf(f.request)
		modify(q)
		_, err = f.svc.ListRuleExecutionRecords(ctx, q)
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	}
	for _, key := range [][]string{{"bad", "length"}, {"!"}, {"AA"}} {
		f.request.PageToken, err = next.codec.NextKeyset(true, key, hash)
		require.NoError(t, err)
		_, err = f.svc.ListRuleExecutionRecords(ctx, f.request)
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	}
}

func TestArchiveCallerAndInputs(t *testing.T) {
	f := setupArchive(t)
	wrong := &principal.Principal{Type: principal.TypeService, ID: "rule", IssuedBy: "rule", TenantID: f.tenant.String()}
	for _, ctx := range []context.Context{t.Context(), principal.WithPrincipal(t.Context(), wrong), policyPrincipal(t.Context(), f.tenant)} {
		_, err := f.svc.ListRuleExecutionRecords(ctx, f.request)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
	}
	ctx := ruleContext(t.Context())
	for _, scope := range []*devicev1.TargetScope{
		nil,
		{DataScope: iamv1.DataScope_DATA_SCOPE_SELF},
		{DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Creator: "system:" + f.device.String()},
		{DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW},
	} {
		_, err := internalActor(f.tenant, scope, 0)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
	}
	f.request.InputMid = "bad"
	_, err := f.svc.ListRuleExecutionRecords(ctx, f.request)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	f.request.InputMid = ""
	f.s.data.MaxBytes = 1
	_, err = f.svc.ListRuleExecutionRecords(ctx, f.request)
	require.ErrorIs(t, err, biz.ErrResponseSizeExceeded)
	_, err = recordProto(f.tenant, f.rule, &archive.Record{})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = NewInternalService(&QueryService{}, archive.Service{})
	require.Error(t, err)
}

func TestArchiveBatchCheck(t *testing.T) {
	f := setupArchive(t)
	ctx := ruleContext(t.Context())
	r := &datav1.BatchCheckRuleExecutionRecordsRequest{
		RequestId: uuid.NewString(), TenantId: f.tenant.String(), RuleId: f.rule.String(),
		Records: []*datav1.RuleExecutionCheck{
			{CheckId: 5, RecordTime: timestamppb.New(f.ts), RecordId: f.mid.String(), ExpectedDigest: strings.Repeat("a", 64)},
			{CheckId: 1, RecordTime: timestamppb.New(f.ts), RecordId: f.conn.String(), ExpectedDigest: strings.Repeat("0", 64)},
		},
	}
	out, err := f.svc.BatchCheckRuleExecutionRecords(ctx, r)
	require.NoError(t, err)
	require.Len(t, out.Results, 2)
	require.Equal(t, uint32(5), out.Results[0].CheckId)
	require.EqualValues(t, archive.Match, out.Results[0].Status)
	require.EqualValues(t, archive.Missing, out.Results[1].Status)
	for _, modify := range []func(*datav1.BatchCheckRuleExecutionRecordsRequest){
		func(q *datav1.BatchCheckRuleExecutionRecordsRequest) { q.RequestId = f.mid.String() },
		func(q *datav1.BatchCheckRuleExecutionRecordsRequest) { q.TenantId = "bad" },
		func(q *datav1.BatchCheckRuleExecutionRecordsRequest) { q.RuleId = "bad" },
		func(q *datav1.BatchCheckRuleExecutionRecordsRequest) { q.Records[0].RecordId = "bad" },
		func(q *datav1.BatchCheckRuleExecutionRecordsRequest) { q.Records[1].CheckId = 5 },
	} {
		q := proto.CloneOf(r)
		modify(q)
		_, err = f.svc.BatchCheckRuleExecutionRecords(ctx, q)
		require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	}
}
