package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type peerRPC struct {
	grpc.ClientConnInterface
	err           error
	at            time.Time
	authorized    bool
	tenant, owner uuid.UUID
	members       []string
	legacy        bool
}

func (p *peerRPC) Invoke(ctx context.Context, _ string, in, out any, _ ...grpc.CallOption) error {
	if _, ok := principal.Token(ctx); ok {
		return errors.New("转发了用户令牌")
	}
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("未设置调用截止时间")
	}
	if p.err != nil {
		return p.err
	}
	switch r := out.(type) {
	case *rulev1.CheckNotificationAuthorizationResponse:
		if !p.legacy {
			r.EventType, r.MergeScope, r.OriginalMid = "RULE", p.tenant.String(), p.owner.String()
		}
		r.Authorized = p.authorized
		r.ValidUntil = timestamppb.New(p.at)
	case *alarmv1.CheckNotificationAuthorizationResponse:
		if !p.legacy {
			r.EventType, r.MergeScope, r.OriginalMid = "TRIGGER", p.tenant.String(), p.owner.String()
		}
		r.Authorized = p.authorized
		r.ValidUntil = timestamppb.New(p.at)
	case *alarmv1.ResolveOnCallResponse:
		r.ScheduleRevision = 1
		r.UserIds = p.members
	case *iamv1.BatchCheckGrantsResponse:
		req, ok := in.(*iamv1.BatchCheckGrantsRequest)
		if !ok {
			return biz.ErrIntegrity
		}
		p.grantReply(req, r)
	case *iamv1.ResolveNotificationRecipientsResponse:
		r.TenantId = p.tenant.String()
		r.Enabled = p.authorized
		r.TenantEpoch = 1
		if p.authorized {
			r.Recipients = []*iamv1.NotificationRecipient{{
				UserId: p.owner.String(), Revision: 1, Available: true, Phone: "+8613812345678",
				MatchedSelectorIndexes: []int32{0},
			}}
		}
	default:
		return biz.ErrIntegrity
	}
	return nil
}

func (p *peerRPC) grantReply(in *iamv1.BatchCheckGrantsRequest, r *iamv1.BatchCheckGrantsResponse) {
	r.TenantId = in.GetTenantId()
	r.Enabled = true
	r.TenantEpoch, r.GrantEpoch, r.TenantRevision, r.Pv, r.OrgTreeVersion = 1, 2, 3, 4, 5
	r.CheckTime = timestamppb.New(p.at)
	for _, q := range in.GetChecks() {
		scope := iamv1.DataScope_DATA_SCOPE_ALL
		if q.GetPurpose() == iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY {
			scope = iamv1.DataScope_DATA_SCOPE_SELF
		}
		if !p.authorized {
			scope = 0
		}
		r.Results = append(r.Results, &iamv1.GrantResult{
			CheckId: q.GetCheckId(), Purpose: q.GetPurpose(), Allowed: p.authorized,
			PrincipalEpoch: 1, Uv: 1, Scope: scope,
		})
	}
}

func peerFixture() (*Authority, *peerRPC) {
	clk := clock.NewFake(time.Unix(1_700_000_000, 0))
	p := &peerRPC{at: clk.Now().Add(time.Hour), authorized: true, tenant: idgen.New(), owner: idgen.New()}
	client := iamclient.New(p)
	return &Authority{
		IAM: client, Grants: iamclient.NewGrantLeases(client, clk),
		Rule: rulev1.NewInternalServiceClient(p), Alarm: alarmv1.NewInternalServiceClient(p), Clock: clk,
	}, p
}

func TestAuthoritySource(t *testing.T) {
	a, p := peerFixture()
	ctx := principal.WithToken(t.Context(), "upstream")
	for _, kind := range []string{biz.SourceRule, biz.SourceAlarm} {
		p.authorized = true
		p.at = a.Clock.Now().Add(time.Hour)
		in := &biz.Intent{Source: kind, MID: p.owner}
		found, err := a.Source(ctx, p.tenant, in)
		require.NoError(t, err)
		require.True(t, found.Authorized)
		require.Equal(t, a.Clock.Now().Add(iamclient.GrantLifetime), found.Until)
		require.Equal(t, p.tenant.String(), found.MergeScope)
		require.Equal(t, p.owner.String(), found.OriginalMID)
		p.legacy = true
		_, err = a.Source(ctx, p.tenant, in)
		require.ErrorIs(t, err, biz.ErrUnavailable)
		p.legacy = false
		in.MID = idgen.New()
		_, err = a.Source(ctx, p.tenant, in)
		require.ErrorIs(t, err, biz.ErrNotFound)
		in.MID = p.owner
		p.at = a.Clock.Now()
		_, err = a.Source(ctx, p.tenant, in)
		require.ErrorIs(t, err, biz.ErrUnavailable)
		p.authorized = false
		found, err = a.Source(ctx, p.tenant, in)
		require.NoError(t, err)
		require.False(t, found.Authorized)
		p.err = biz.ErrNotFound
		_, err = a.Source(ctx, p.tenant, in)
		require.ErrorIs(t, err, biz.ErrNotFound)
		p.err = nil
	}
	_, err := a.Source(ctx, p.tenant, &biz.Intent{Source: biz.SourceTest})
	require.ErrorIs(t, err, biz.ErrDenied)
}

func TestAuthorityOnCall(t *testing.T) {
	a, p := peerFixture()
	ctx := principal.WithToken(t.Context(), "upstream")
	group := idgen.New()
	p.members = []string{p.owner.String()}
	ids, rev, err := a.OnCall(ctx, p.tenant, group, p.at)
	require.NoError(t, err)
	require.Equal(t, int64(1), rev)
	require.Equal(t, []uuid.UUID{p.owner}, ids)
	p.members = []string{"bad"}
	_, _, err = a.OnCall(ctx, p.tenant, group, p.at)
	require.ErrorIs(t, err, biz.ErrIntegrity)
	p.members = make([]string, 501)
	_, _, err = a.OnCall(ctx, p.tenant, group, p.at)
	require.ErrorIs(t, err, biz.ErrSelector)
	p.err = biz.ErrDenied
	_, _, err = a.OnCall(ctx, p.tenant, group, p.at)
	require.ErrorIs(t, err, biz.ErrDenied)
}

func TestAuthorityRecipients(t *testing.T) {
	a, p := peerFixture()
	ctx := principal.WithToken(t.Context(), "upstream")
	selectors := []biz.Selector{
		{Kind: biz.Department, ID: idgen.New(), Descendants: true},
		{Kind: biz.Role, ID: idgen.New()},
	}
	got, err := a.Recipients(ctx, p.tenant, selectors, "PHONE", []uuid.UUID{p.owner})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, p.owner, got[0].UserID)
	require.Equal(t, "+8613812345678", got[0].Address)
	_, err = a.Recipients(ctx, p.tenant, selectors, "UNKNOWN", nil)
	require.ErrorIs(t, err, biz.ErrSelector)
	_, err = a.Recipients(ctx, p.tenant, []biz.Selector{{Kind: biz.External}}, "", nil)
	require.ErrorIs(t, err, biz.ErrSelector)
	p.authorized = false
	_, err = a.Recipients(ctx, p.tenant, selectors, "", nil)
	require.ErrorIs(t, err, biz.ErrDenied)
	p.err = errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "too many recipients")
	_, err = a.Recipients(ctx, p.tenant, selectors, "", nil)
	require.ErrorIs(t, err, biz.ErrSelector)
	p.err = errorx.ResourceExhausted(errorx.ReasonRateLimited, "busy")
	_, err = a.Recipients(ctx, p.tenant, selectors, "", nil)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestAuthorityGrantPurposes(t *testing.T) {
	a, p := peerFixture()
	ctx := principal.WithToken(t.Context(), "upstream")
	grants := []biz.Grant{
		{UserID: p.owner, Purpose: "SELF_ADDRESS_VERIFY"},
		{UserID: idgen.New(), Purpose: "PERMISSIONS", Permissions: []string{"notify:channel:read"}},
	}
	_, err := a.Check(ctx, p.tenant, grants)
	require.ErrorIs(t, err, biz.ErrDenied)
	self, err := a.Check(ctx, p.tenant, grants[:1])
	require.NoError(t, err)
	require.Equal(t, principal.ScopeSelf, self[0].Scope)
	grants = grants[1:]
	out, err := a.Check(ctx, p.tenant, grants)
	require.NoError(t, err)
	require.Equal(t, principal.ScopeAll, out[0].Scope)
	out, err = a.Check(ctx, p.tenant, out)
	require.NoError(t, err)
	require.Equal(t, int64(2), out[0].GrantEpoch)
	for _, bad := range [][]biz.Grant{
		nil, make([]biz.Grant, 101),
		{{UserID: p.owner}},
		{{UserID: p.owner, Purpose: "PERMISSIONS"}},
		{{UserID: p.owner, Purpose: "SELF_ADDRESS_VERIFY", GrantEpoch: 2}},
	} {
		_, err = a.Check(ctx, p.tenant, bad)
		require.ErrorIs(t, err, biz.ErrDenied)
	}
	p.authorized = false
	_, err = a.Check(ctx, p.tenant, grants)
	require.ErrorIs(t, err, biz.ErrDenied)
	p.err = errors.New("timeout")
	_, err = a.Check(ctx, p.tenant, grants)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}
