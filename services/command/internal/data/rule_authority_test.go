package data

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type deviceAuthorityStub struct {
	devicev1.InternalServiceClient
	t       *testing.T
	key     biz.Key
	targets *devicev1.ResolveDeviceTargetsResponse
	err     error
}

func (s *deviceAuthorityStub) ResolveDeviceTargets(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest,
	_ ...grpc.CallOption,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	_, ok := principal.Token(ctx)
	require.False(s.t, ok)
	_, ok = ctx.Deadline()
	require.True(s.t, ok)
	require.True(s.t, req.GetRequireCurrentScope())
	require.Equal(s.t, iamv1.DataScope_DATA_SCOPE_ALL, req.GetScope().GetDataScope())
	require.Equal(s.t, s.key.TenantID.String(), req.GetTenantId())
	require.Equal(s.t, []string{s.key.ID.String()}, req.GetDeviceIds().GetDeviceIds())
	return s.targets, s.err
}

func TestRuleTargetRequiresCurrentEvidence(t *testing.T) {
	key := biz.Key{TenantID: idgen.New(), ID: idgen.New()}
	product := idgen.New()
	for _, tc := range []struct {
		name           string
		change         func(*devicev1.ResolveDeviceTargetsResponse)
		upstream, want error
	}{
		{"current", nil, nil, nil},
		{"disabled", func(r *devicev1.ResolveDeviceTargetsResponse) { r.Targets[0].Disabled = new(true) }, nil, biz.ErrRuleRevoked},
		{"legacy", func(r *devicev1.ResolveDeviceTargetsResponse) { r.Targets[0].Disabled = nil }, nil, biz.ErrUnavailable},
		{"missing time", func(r *devicev1.ResolveDeviceTargetsResponse) { r.Targets[0].CreateTime = nil }, nil, biz.ErrUnavailable},
		{"excluded", func(r *devicev1.ResolveDeviceTargetsResponse) { r.ExcludedCount = 1 }, nil, biz.ErrRuleRevoked},
		{"deleted", func(r *devicev1.ResolveDeviceTargetsResponse) { r.Targets = nil }, nil, biz.ErrRuleRevoked},
		{"different id", func(r *devicev1.ResolveDeviceTargetsResponse) { r.Targets[0].DeviceId = idgen.NewString() }, nil, biz.ErrUnavailable},
		{"ambiguous", func(r *devicev1.ResolveDeviceTargetsResponse) { r.NextPageToken = "next" }, nil, biz.ErrUnavailable},
		{"not found", nil, biz.ErrDeviceNotFound, biz.ErrRuleRevoked},
		{"timeout", nil, context.DeadlineExceeded, biz.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{{
				DeviceId: key.ID.String(), DeviceName: "dev1", ProductId: product.String(),
				Disabled: new(false), CreateTime: timestamppb.New(time.Unix(1, 0)),
			}}}
			if tc.change != nil {
				tc.change(res)
			}
			auth := NewRuleAuthority(&deviceAuthorityStub{t: t, key: key, targets: res, err: tc.upstream}, nil, nil)
			d, err := auth.Target(principal.WithToken(t.Context(), "inbound"), key)
			require.ErrorIs(t, err, tc.want)
			if tc.want == nil {
				require.Equal(t, biz.Device{ProductID: product, Name: "dev1"}, d)
			} else {
				require.Empty(t, d)
			}
		})
	}
}

type intentAuthorityStub struct {
	rulev1.InternalServiceClient
	t       *testing.T
	command biz.Command
	result  *rulev1.AuthorizeCommandDispatchResponse
	err     error
}

func (s *intentAuthorityStub) AuthorizeCommandDispatch(ctx context.Context, req *rulev1.AuthorizeCommandDispatchRequest,
	_ ...grpc.CallOption,
) (*rulev1.AuthorizeCommandDispatchResponse, error) {
	_, ok := principal.Token(ctx)
	require.False(s.t, ok)
	require.Equal(s.t, s.command.TenantID.String(), req.GetTenantId())
	require.Equal(s.t, s.command.DeviceID.String(), req.GetDeviceId())
	require.Equal(s.t, s.command.Rule.VersionID.String(), req.GetVersionId())
	require.Equal(s.t, s.command.Rule.ActionID.String(), req.GetActionId())
	require.Equal(s.t, s.command.Rule.RequestHash[:], req.GetRequestHash())
	return s.result, s.err
}

func TestRuleAuthorityDeniesBeforeIAM(t *testing.T) {
	c := biz.Command{
		Ref: biz.Ref{TenantID: idgen.New(), DeviceID: idgen.New()},
		Rule: &biz.RuleAction{
			ActionID: idgen.New(), VersionID: idgen.New(), RequestHash: [32]byte{13},
			Grant: biz.RuleGrant{TenantEpoch: 2, PrincipalEpoch: 3, GrantEpoch: 4},
		},
	}
	type response = rulev1.AuthorizeCommandDispatchResponse
	for _, tc := range []struct {
		name           string
		change         func(*response)
		upstream, want error
	}{
		{"disabled", func(r *response) { r.Allowed = false }, nil, biz.ErrRuleRevoked},
		{"missing grant", func(r *response) { r.Grant = nil }, nil, biz.ErrRuleRevoked},
		{"grant tenant stale", func(r *response) { r.Grant.TenantEpoch-- }, nil, biz.ErrEpochRegression},
		{"tenant stale", func(r *response) { r.TenantEpoch-- }, nil, biz.ErrEpochRegression},
		{"principal stale", func(r *response) { r.Grant.PrincipalEpoch-- }, nil, biz.ErrEpochRegression},
		{"role stale", func(r *response) { r.Grant.GrantEpoch-- }, nil, biz.ErrEpochRegression},
		{"new role", func(r *response) { r.Grant.GrantEpoch++ }, nil, biz.ErrRuleRevoked},
		{"different member", func(r *response) { r.Grant.MembershipDigest = []byte("different") }, nil, biz.ErrRuleRevoked},
		{"invalid expiry", func(r *response) { r.ValidUntil = nil }, nil, biz.ErrUnavailable},
		{"denied", nil, biz.ErrDenied, biz.ErrRuleRevoked},
		{"timeout", nil, context.DeadlineExceeded, biz.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := &response{Allowed: true, TenantEpoch: 2, Grant: commandGrant(&c.Rule.Grant), ValidUntil: timestamppb.New(time.Unix(5, 0))}
			if tc.change != nil {
				tc.change(res)
			}
			auth := NewRuleAuthority(nil, &intentAuthorityStub{t: t, command: c, result: res, err: tc.upstream}, nil)
			permit, err := auth.Permit(principal.WithToken(t.Context(), "inbound"), c)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, permit.CanDispatch)
			require.Zero(t, permit.Until)
		})
	}
}

type commandGrantRPC struct {
	grpc.ClientConnInterface
	t          *testing.T
	response   *iamv1.BatchCheckGrantsResponse
	authorizer string
}

func (g *commandGrantRPC) Invoke(ctx context.Context, method string, req, resp any, _ ...grpc.CallOption) error {
	g.t.Helper()
	_, incoming := principal.Token(ctx)
	require.False(g.t, incoming)
	require.Equal(g.t, iamv1.InternalService_BatchCheckGrants_FullMethodName, method)
	q := req.(*iamv1.BatchCheckGrantsRequest)
	require.Equal(g.t, g.response.GetTenantId(), q.GetTenantId())
	require.Len(g.t, q.GetChecks(), 1)
	item := q.GetChecks()[0]
	require.Equal(g.t, commonv1.PrincipalType_PRINCIPAL_TYPE_USER, item.GetPrincipalType())
	require.Equal(g.t, g.authorizer, item.GetAuthorizerId())
	require.Equal(g.t, []string{"command:property:set", "device:device:read", "product:thingModel:read", "rule:rule:publish"},
		item.GetRequiredPermissions())
	require.EqualValues(g.t, 2, item.GetExpectedEpochs().GetTenantEpoch())
	require.EqualValues(g.t, 3, item.GetExpectedEpochs().GetPrincipalEpoch())
	require.EqualValues(g.t, 4, item.GetExpectedEpochs().GetGrantEpoch())
	proto.Merge(resp.(*iamv1.BatchCheckGrantsResponse), g.response)
	return nil
}

func TestRuleAuthorityUsesOriginalGrant(t *testing.T) {
	t.Parallel()
	type response = iamv1.BatchCheckGrantsResponse
	for _, tc := range []struct {
		name   string
		change func(*response)
		want   error
	}{
		{"all", nil, nil},
		{"scope self", func(r *response) { r.Results[0].Scope = iamv1.DataScope_DATA_SCOPE_SELF }, biz.ErrRuleRevoked},
		{"regressed role", func(r *response) {
			r.GrantEpoch--
			r.Results[0].Allowed = false
			r.Results[0].Scope = iamv1.DataScope_DATA_SCOPE_UNSPECIFIED
		}, biz.ErrEpochRegression},
		{"invalid allowed epochs", func(r *response) { r.GrantEpoch++ }, biz.ErrUnavailable},
		{"empty batch", func(r *response) { r.Results = nil }, biz.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(1700000000, 0))
			c := biz.Command{
				Ref: biz.Ref{TenantID: idgen.New(), DeviceID: idgen.New()}, Type: biz.Set, Method: "thing.property.set",
				Rule: &biz.RuleAction{
					ActionID: idgen.New(), VersionID: idgen.New(), RequestHash: [32]byte{3},
					Grant: biz.RuleGrant{AuthorizerID: idgen.New(), TenantEpoch: 2, PrincipalEpoch: 3, GrantEpoch: 4},
				},
			}
			res := &response{
				TenantId: c.TenantID.String(), Enabled: true, TenantRevision: 1, TenantEpoch: 2,
				Pv: 1, GrantEpoch: 4, OrgTreeVersion: 1, CheckTime: timestamppb.New(clk.Now()),
				Results: []*iamv1.GrantResult{{
					CheckId: 1, Allowed: true, Scope: iamv1.DataScope_DATA_SCOPE_ALL,
					Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS, PrincipalEpoch: 3, Uv: 1,
				}},
			}
			if tc.change != nil {
				tc.change(res)
			}
			client := iamclient.New(&commandGrantRPC{t: t, response: res, authorizer: c.Rule.Grant.AuthorizerID.String()})
			leases := iamclient.NewGrantLeases(client, clk)
			source := &intentAuthorityStub{t: t, command: c, result: &rulev1.AuthorizeCommandDispatchResponse{
				Allowed: true, TenantEpoch: 2, Grant: commandGrant(&c.Rule.Grant), ValidUntil: timestamppb.New(clk.Now().Add(time.Second)),
			}}
			auth := NewRuleAuthority(nil, source, leases)
			ctx := principal.WithToken(t.Context(), "inbound")
			permit, err := auth.Permit(ctx, c)
			require.ErrorIs(t, err, tc.want)
			if tc.want != nil {
				require.Nil(t, permit.CanDispatch)
				return
			}
			require.True(t, permit.CanDispatch())
			leases.Handlers()[0].Reset()
			require.False(t, permit.CanDispatch(), "撤权广播复位后旧许可失效")
			refreshed, err := auth.Permit(ctx, c)
			require.NoError(t, err)
			require.True(t, refreshed.CanDispatch())
			clk.Advance(time.Second)
			require.False(t, refreshed.CanDispatch(), "首次复核后的 1 秒预算不能续期")
		})
	}
}
