package subscription

import (
	"context"
	"crypto/rand"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	"github.com/linxin2429/Starling/services/rule/internal/testkit/subtest"
)

type suite struct {
	*Service
	db                 *subtest.Backend
	clk                *clock.Fake
	parent, name, etag string
}

func fixture(t *testing.T, n int64) *suite {
	t.Helper()
	clk := clock.NewFake(clock.Real().Now().UTC().Truncate(time.Microsecond))
	backend, domain := subtest.New(clk, n)
	cmd := backend.Command("get")
	pager, err := pagination.NewPager(rand.Text()+rand.Text(), "")
	require.NoError(t, err)
	return &suite{
		Service: &Service{Domain: domain, Clock: clk, Pager: pager},
		db:      backend, clk: clk, parent: collection + "/" + cmd.Key.Subscription,
		name: groupName(cmd.Key.Subscription, cmd.Key.Group), etag: aip.Etag(1),
	}
}

func subject(a biz.Actor) *principal.Principal {
	p := &principal.Principal{
		Type: principal.TypeUser, ID: a.ID, TenantID: a.Tenant, DataScope: principal.ScopeAll, IssuedBy: "apigw",
	}
	if a.App {
		p.Type, p.AccessKeyRef, p.AppRevision = principal.TypeApp, a.KeyRef, a.AppRevision
	}
	return p
}

func (s *suite) admin(ctx context.Context) context.Context {
	return principal.WithPrincipal(ctx, subject(s.db.User))
}

func (s *suite) client(ctx context.Context) context.Context {
	ctx = principal.WithPrincipal(ctx, subject(s.db.App))
	return grpcx.WithClientInfo(ctx, grpcx.ClientInfo{Trusted: true, IP: "127.0.0.1"})
}

func (s *suite) ticket(t *testing.T) string {
	t.Helper()
	r, err := s.IssueSubscriptionGroupTicket(s.client(t.Context()), &v1.IssueSubscriptionGroupTicketRequest{
		Name: s.name, Etag: s.etag, RequestId: uuid.NewV4().String(),
	})
	require.NoError(t, err)
	require.Len(t, r.GetTicket(), 43)
	require.Equal(t, int64(1), r.GetGroupRevision())
	return r.GetTicket()
}

func TestSubscriptions(t *testing.T) {
	t.Parallel()
	s := fixture(t, 0)
	ctx := s.admin(t.Context())
	old, err := s.GetRuleSubscription(ctx, &v1.GetRuleSubscriptionRequest{Name: s.parent})
	require.NoError(t, err)
	require.Equal(t, v1.RuleSubscription_STATE_ENABLED, old.GetState())
	require.Equal(t, v1.SubscriptionSource_KIND_PROPERTY, old.GetSources()[0].GetKind())
	require.Equal(t, v1.SubscriptionField_TYPE_DOUBLE, old.GetProjection()[0].GetScalarType())
	require.Equal(t, int32(1), old.GetProjection()[0].GetPrecision())
	old.Name, old.Etag = "", ""
	r, err := s.CreateRuleSubscription(ctx, &v1.CreateRuleSubscriptionRequest{
		RuleSubscription: old, RequestId: uuid.NewV4().String(),
	})
	require.NoError(t, err)
	require.NotEqual(t, s.parent, r.GetName())
	require.Equal(t, v1.RuleSubscription_STATE_DISABLED, r.GetState())
	r, err = s.EnableRuleSubscription(ctx, &v1.EnableRuleSubscriptionRequest{
		Name: r.GetName(), Etag: r.GetEtag(), Reason: "启用", RequestId: uuid.NewV4().String(),
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), r.GetRevision())
	retention := durationpb.New(12 * time.Hour)
	preview, err := s.PreviewRuleSubscriptionRetention(ctx, &v1.PreviewRuleSubscriptionRetentionRequest{
		Name: r.GetName(), Etag: r.GetEtag(), MaxMessages: 1234, RetentionDuration: retention,
	})
	require.NoError(t, err)
	require.Len(t, preview.GetDiffDigest(), 32)
	r, err = s.UpdateRuleSubscription(ctx, &v1.UpdateRuleSubscriptionRequest{
		RuleSubscription: &v1.RuleSubscription{
			Name: r.GetName(), Etag: r.GetEtag(), RetentionDuration: retention, MaxMessages: 1234,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"retention_duration", "max_messages"}},
		Reason:     "测试预览", AcceptLoss: true, DiffDigest: preview.GetDiffDigest(),
	})
	require.NoError(t, err)
	require.Equal(t, int32(1234), r.GetMaxMessages())
	require.Equal(t, 12*time.Hour, r.GetRetentionDuration().AsDuration())
	r, err = s.DisableRuleSubscription(ctx, &v1.DisableRuleSubscriptionRequest{
		Name: r.GetName(), Etag: r.GetEtag(), Reason: "停用",
	})
	require.NoError(t, err)
	_, err = s.DeleteRuleSubscription(ctx, &v1.DeleteRuleSubscriptionRequest{Name: r.GetName(), Etag: r.GetEtag()})
	require.NoError(t, err)
}

func TestGroups(t *testing.T) {
	t.Parallel()
	s := fixture(t, 5)
	ctx := s.admin(t.Context())
	old, err := s.GetSubscriptionGroup(ctx, &v1.GetSubscriptionGroupRequest{Name: s.name})
	require.NoError(t, err)
	require.Equal(t, v1.SubscriptionGroup_START_EARLIEST, old.GetStart())
	group, err := s.CreateSubscriptionGroup(ctx, &v1.CreateSubscriptionGroupRequest{
		Parent: s.parent, SubscriptionGroup: &v1.SubscriptionGroup{
			DisplayName: "归档", Apps: old.GetApps(), Start: old.GetStart(),
			LeaseDuration: durationpb.New(12 * time.Second), MaxInflight: 10,
		},
	})
	require.NoError(t, err)
	require.NotEqual(t, s.name, group.GetName())
	require.Equal(t, int64(5), group.GetTail())
	group, err = s.UpdateSubscriptionGroup(ctx, &v1.UpdateSubscriptionGroupRequest{
		SubscriptionGroup: &v1.SubscriptionGroup{
			Name: group.GetName(), Etag: group.GetEtag(), Apps: append(old.GetApps(), "apps/"+idgen.NewString()),
		}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"apps"}},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), group.GetGroupRevision())
	group, err = s.PauseSubscriptionGroup(ctx, &v1.PauseSubscriptionGroupRequest{
		Name: group.GetName(), Etag: group.GetEtag(), Reason: "调整",
	})
	require.NoError(t, err)
	require.Equal(t, v1.SubscriptionGroup_STATE_PAUSED, group.GetState())
	preview, err := s.PreviewSubscriptionGroupSeek(ctx, &v1.PreviewSubscriptionGroupSeekRequest{
		Name: group.GetName(), Etag: group.GetEtag(), TargetPosition: 6,
	})
	require.NoError(t, err)
	require.Len(t, preview.GetSkipped(), 1)
	require.Equal(t, int64(5), preview.GetSkipped()[0].GetThroughPosition())
	group, err = s.SeekSubscriptionGroup(ctx, &v1.SeekSubscriptionGroupRequest{
		Name: group.GetName(), Etag: group.GetEtag(), TargetPosition: 6, Generation: preview.GetGeneration(),
		DiffDigest: preview.GetDiffDigest(), AcceptLoss: true, Reason: "已归档",
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), group.GetGeneration())
	group, err = s.ResumeSubscriptionGroup(ctx, &v1.ResumeSubscriptionGroupRequest{
		Name: group.GetName(), Etag: group.GetEtag(), Reason: "归档完成",
	})
	require.NoError(t, err)
	require.Equal(t, v1.SubscriptionGroup_STATE_ACTIVE, group.GetState())
	group, err = s.PauseSubscriptionGroup(ctx, &v1.PauseSubscriptionGroupRequest{
		Name: group.GetName(), Etag: group.GetEtag(),
	})
	require.NoError(t, err)
	_, err = s.DeleteSubscriptionGroup(ctx, &v1.DeleteSubscriptionGroupRequest{
		Name: group.GetName(), Etag: group.GetEtag(),
	})
	require.NoError(t, err)
}

func TestListAndGaps(t *testing.T) {
	t.Parallel()
	s := fixture(t, 5)
	ctx := s.admin(t.Context())
	req := &v1.ListRuleSubscriptionsRequest{PageSize: 1, Filter: `state = "ENABLED"`, OrderBy: "create_time desc"}
	subs, err := s.ListRuleSubscriptions(ctx, req)
	require.NoError(t, err)
	require.Len(t, subs.GetRuleSubscriptions(), 1)
	require.NotEmpty(t, subs.GetNextPageToken())
	req.PageToken = subs.GetNextPageToken()
	subs, err = s.ListRuleSubscriptions(ctx, req)
	require.NoError(t, err)
	require.Empty(t, subs.GetNextPageToken())
	req.Filter = ""
	_, err = s.ListRuleSubscriptions(ctx, req)
	require.Error(t, err)
	for _, invalid := range []*v1.ListRuleSubscriptionsRequest{
		{Filter: `state = "unknown"`}, {Filter: `secret = "abc"`}, {OrderBy: "name desc"}, {OrderBy: "missing asc"},
	} {
		_, err = s.ListRuleSubscriptions(ctx, invalid)
		require.Error(t, err)
	}
	groups, err := s.ListSubscriptionGroups(ctx, &v1.ListSubscriptionGroupsRequest{Parent: s.parent})
	require.NoError(t, err)
	require.Len(t, groups.GetSubscriptionGroups(), 2)
	gapReq := &v1.ListSubscriptionGroupGapsRequest{PageSize: 1, Parent: s.name}
	gaps, err := s.ListSubscriptionGroupGaps(ctx, gapReq)
	require.NoError(t, err)
	require.Len(t, gaps.GetSubscriptionGroupGaps(), 1)
	require.NotEmpty(t, gaps.GetNextPageToken())
	gapReq.PageToken = gaps.GetNextPageToken()
	gaps, err = s.ListSubscriptionGroupGaps(ctx, gapReq)
	require.NoError(t, err)
	require.Empty(t, gaps.GetNextPageToken())
	gapReq.EndTime = timestamppb.New(s.clk.Now())
	_, err = s.ListSubscriptionGroupGaps(ctx, gapReq)
	require.Error(t, err)
	gapReq.StartTime = timestamppb.New(s.clk.Now().Add(-time.Hour))
	gapReq.PageSize, gapReq.PageToken = 0, ""
	gaps, err = s.ListSubscriptionGroupGaps(ctx, gapReq)
	require.NoError(t, err)
	require.Len(t, gaps.GetSubscriptionGroupGaps(), 2)
}

func TestPullAndReceipts(t *testing.T) {
	t.Parallel()
	s := fixture(t, 2)
	ctx := s.client(t.Context())
	req := &v1.PullSubscriptionMessagesRequest{Name: s.name, Etag: s.etag, RequestId: uuid.NewV4().String()}
	batch, err := s.PullSubscriptionMessages(ctx, req)
	require.NoError(t, err)
	require.Len(t, batch.GetMessages(), 2)
	require.Equal(t, v1.PullSubscriptionMessagesResponse_STATE_READY, batch.GetState())
	first, second := batch.GetMessages()[0], batch.GetMessages()[1]
	require.JSONEq(t, `{"temp":19.5}`, string(first.GetPayload()))
	report, err := s.ExtendSubscriptionLeases(ctx, &v1.ExtendSubscriptionLeasesRequest{
		Name: s.name, Etag: s.etag, Generation: batch.GetGeneration(), RequestId: uuid.NewV4().String(),
		Receipts: []*v1.SubscriptionExtension{{
			Position: 1, ReceiptToken: first.GetReceiptToken(), Extension: durationpb.New(time.Second),
		}},
	})
	require.NoError(t, err)
	require.Equal(t, v1.SubscriptionReceiptResult_RESULT_EXTENDED, report.GetResults()[0].GetResult())
	require.Equal(t, first.GetLeaseExpireTime().AsTime().Add(time.Second), report.GetResults()[0].GetLeaseExpireTime().AsTime())
	report, err = s.NackSubscriptionMessages(ctx, &v1.NackSubscriptionMessagesRequest{
		Name: s.name, Etag: s.etag, Generation: batch.GetGeneration(), RequestId: uuid.NewV4().String(),
		Receipts: []*v1.SubscriptionNack{{
			Position: 2, ReceiptToken: second.GetReceiptToken(), RetryDelay: durationpb.New(3 * time.Second),
			Reason: v1.SubscriptionNackReason_SUBSCRIPTION_NACK_REASON_BUSY,
		}},
	})
	require.NoError(t, err)
	require.Equal(t, v1.SubscriptionReceiptResult_RESULT_REQUEUED, report.GetResults()[0].GetResult())
	report, err = s.AckSubscriptionMessages(ctx, &v1.AckSubscriptionMessagesRequest{
		Name: s.name, Etag: s.etag, Generation: batch.GetGeneration(), RequestId: uuid.NewV4().String(),
		Receipts: []*v1.SubscriptionReceipt{
			{Position: 2, ReceiptToken: second.GetReceiptToken()},
			{Position: 1, ReceiptToken: first.GetReceiptToken()},
		},
	})
	require.NoError(t, err)
	require.Equal(t, v1.SubscriptionReceiptResult_RESULT_STALE_RECEIPT, report.GetResults()[0].GetResult())
	require.Equal(t, v1.SubscriptionReceiptResult_RESULT_ACKED, report.GetResults()[1].GetResult())
	require.Equal(t, int64(1), report.GetCommitted())
	stats, err := s.GetSubscriptionGroupStats(ctx, &v1.GetSubscriptionGroupStatsRequest{Name: s.name})
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.GetOutstanding())
	req.RequestId = uuid.NewV4().String()
	batch, err = s.PullSubscriptionMessages(ctx, req)
	require.NoError(t, err)
	require.Empty(t, batch.GetMessages())
	require.Equal(t, 3*time.Second, batch.GetRetryAfter().AsDuration())
	require.NotEmpty(t, s.ticket(t))
}

func TestInvalidRequests(t *testing.T) {
	t.Parallel()
	s := fixture(t, 1)
	ctx := s.client(t.Context())
	req := &v1.PullSubscriptionMessagesRequest{Name: s.name, Etag: s.etag, RequestId: uuid.NewV4().String()}
	_, err := s.PullSubscriptionMessages(t.Context(), req)
	require.ErrorIs(t, err, biz.ErrDenied)
	for _, edit := range []func(*principal.Principal){
		func(p *principal.Principal) { p.PlatformAdmin = true },
		func(p *principal.Principal) { p.DataScope = principal.ScopeSelf },
		func(p *principal.Principal) { p.IssuedBy = "unknown" },
		func(p *principal.Principal) { p.AccessKeyRef = "" },
		func(p *principal.Principal) { p.HomeTenantID = p.TenantID },
	} {
		p := subject(s.db.App)
		edit(p)
		_, err = s.PullSubscriptionMessages(principal.WithPrincipal(ctx, p), req)
		require.ErrorIs(t, err, biz.ErrDenied)
	}
	for _, edit := range []func(*v1.PullSubscriptionMessagesRequest){
		func(r *v1.PullSubscriptionMessagesRequest) { r.Etag = "" },
		func(r *v1.PullSubscriptionMessagesRequest) { r.Name += "/" },
		func(r *v1.PullSubscriptionMessagesRequest) { r.RequestId = idgen.NewString() },
		func(r *v1.PullSubscriptionMessagesRequest) { r.WaitDuration = durationpb.New(3 * time.Second) },
	} {
		r := proto.CloneOf(req)
		edit(r)
		_, err = s.PullSubscriptionMessages(ctx, r)
		require.Error(t, err)
	}
	_, err = s.IssueSubscriptionGroupTicket(grpcx.WithClientInfo(ctx, grpcx.ClientInfo{}),
		&v1.IssueSubscriptionGroupTicketRequest{Name: s.name, Etag: s.etag})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.GetRuleSubscription(ctx, &v1.GetRuleSubscriptionRequest{Name: "other/" + idgen.NewString()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	for _, items := range [][]*v1.SubscriptionReceipt{nil, {{Position: 1, ReceiptToken: "invalid"}}} {
		_, err = s.AckSubscriptionMessages(ctx, &v1.AckSubscriptionMessagesRequest{
			Name: s.name, Etag: s.etag, Generation: 1, Receipts: items,
		})
		require.ErrorIs(t, err, biz.ErrInvalid)
	}
	_, err = inputGroup(&v1.SubscriptionGroup{Apps: []string{"bad"}})
	require.ErrorIs(t, err, biz.ErrInvalid)
	_, err = inputSub(&v1.RuleSubscription{Sources: []*v1.SubscriptionSource{{Product: "bad"}}})
	require.ErrorIs(t, err, biz.ErrInvalid)
	_, err = checksum([]byte{1})
	require.ErrorIs(t, err, biz.ErrInvalid)
}
