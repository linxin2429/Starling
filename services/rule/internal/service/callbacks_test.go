package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type callbackRuntime struct {
	workflow.Views
	err    error
	rule   string
	until  time.Time
	action string
}

func (r *callbackRuntime) CheckNotificationAuthorization(
	_ context.Context,
	t, n, a, route string,
	rev int64,
	d []byte,
) (time.Time, string, error) {
	if t != trialTenant || n != trialCandidate || route != trialBase || rev != 1 || len(d) != 32 {
		return time.Time{}, "", catalog.ErrMissing
	}
	r.action = a
	return r.until, r.rule, r.err
}

func (r *callbackRuntime) AuthorizeCommandDispatch(
	_ context.Context,
	t, a, d, v string,
	h []byte,
) (workflow.CommandPermit, error) {
	if t != trialTenant || d != trialDevice || v != trialBase || len(h) != 32 {
		return workflow.CommandPermit{}, catalog.ErrMissing
	}
	r.action = a
	return workflow.CommandPermit{
		ValidUntil: r.until,
		Grant: workflow.Grant{
			AuthorizerID:   trialUser,
			TenantEpoch:    1,
			PrincipalEpoch: 2,
			GrantEpoch:     3,
		},
		TargetPolicyRevision: 11,
		ModelVersion:         5,
		ScriptVersion:        7,
		ProductID:            trialCandidate,
	}, r.err
}

func (r *callbackRuntime) AuthorizeSinkAttempt(
	_ context.Context,
	in *rulev1.AuthorizeSinkAttemptRequest,
) (*rulev1.AuthorizeSinkAttemptResponse, error) {
	if in.GetGroup() != "blue" {
		return nil, catalog.ErrMissing
	}
	return &rulev1.AuthorizeSinkAttemptResponse{}, r.err
}

func callbackFixture(service string) (*Service, *callbackRuntime, *principal.Principal) {
	clk := clock.NewFake(time.Unix(100, 0))
	rt := &callbackRuntime{rule: trialRule, until: clk.Now().Add(time.Second)}
	s := &Service{Callbacks: make(chan struct{}, 1), Runtime: rt, Clock: clk, Sink: rt}
	return s, rt, &principal.Principal{Type: principal.TypeService, ID: service, IssuedBy: service}
}

func TestNotificationOriginCallback(t *testing.T) {
	s, rt, p := callbackFixture("notify")
	ctx := principal.WithPrincipal(t.Context(), p)
	req := &rulev1.CheckNotificationAuthorizationRequest{
		TenantId: trialTenant, NotificationId: trialCandidate, ActionId: trialDevice,
		RouteId: trialBase, RouteRevision: 1, RequestDigest: make([]byte, 32),
	}
	out, err := s.CheckNotificationAuthorization(ctx, req)
	require.NoError(t, err)
	require.True(t, out.GetAuthorized())
	require.True(t, rt.until.Equal(out.GetValidUntil().AsTime()))
	require.Equal(t, trialDevice, rt.action)
	require.Equal(t, trialDevice, out.GetOriginalMid())
	require.Equal(t, "RULE", out.GetEventType())
	require.Equal(t, trialRule, out.GetMergeScope())
	require.False(t, out.GetStorm())
	rt.err = catalog.ErrDenied
	denied, err := s.CheckNotificationAuthorization(ctx, req)
	require.NoError(t, err)
	require.False(t, denied.GetAuthorized())
	require.Empty(t, denied.GetMergeScope())
	rt.err = catalog.ErrMissing
	_, err = s.CheckNotificationAuthorization(ctx, req)
	require.ErrorIs(t, err, catalog.ErrMissing)
	rt.err = nil
	rt.rule = "foreign"
	_, err = s.CheckNotificationAuthorization(ctx, req)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	rt.rule = trialRule
	rt.until = s.Clock.Now()
	_, err = s.CheckNotificationAuthorization(ctx, req)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	require.Empty(t, s.Callbacks)
}

func TestCommandCallback(t *testing.T) {
	s, rt, p := callbackFixture("command")
	ctx := principal.WithPrincipal(t.Context(), p)
	req := &rulev1.AuthorizeCommandDispatchRequest{
		TenantId:    trialTenant,
		ActionId:    trialRule,
		DeviceId:    trialDevice,
		VersionId:   trialBase,
		RequestHash: make([]byte, 32),
	}
	out, err := s.AuthorizeCommandDispatch(ctx, req)
	require.NoError(t, err)
	require.True(t, out.GetAllowed())
	require.Equal(t, trialRule, rt.action)
	require.Equal(t, trialUser, out.GetGrant().GetAuthorizerId())
	require.EqualValues(t, 11, out.GetGrant().GetTargetPolicyRevision())
	require.EqualValues(t, 3, out.GetGrant().GetGrantEpoch())
	require.EqualValues(t, 5, out.GetGrant().GetModelVersion())
	rt.err = catalog.ErrDenied
	denied, err := s.AuthorizeCommandDispatch(ctx, req)
	require.NoError(t, err)
	require.False(t, denied.GetAllowed())
	rt.err = catalog.ErrMissing
	_, err = s.AuthorizeCommandDispatch(ctx, req)
	require.ErrorIs(t, err, catalog.ErrMissing)
	rt.err = nil
	rt.until = s.Clock.Now()
	_, err = s.AuthorizeCommandDispatch(ctx, req)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
}

func TestCallbackCallerAndQuota(t *testing.T) {
	s, _, p := callbackFixture("rule-sink-blue")
	req := &rulev1.AuthorizeSinkAttemptRequest{Group: "blue", TenantId: trialTenant}
	_, err := s.AuthorizeSinkAttempt(t.Context(), req)
	require.ErrorIs(t, err, catalog.ErrDenied)
	ctx := principal.WithPrincipal(t.Context(), p)
	_, err = s.AuthorizeSinkAttempt(ctx, req)
	require.NoError(t, err)
	req.Group = "green"
	_, err = s.AuthorizeSinkAttempt(ctx, req)
	require.ErrorIs(t, err, catalog.ErrDenied)
	req.Group = "blue"
	release, err := s.callback(ctx, trialTenant, "rule-sink-blue")
	require.NoError(t, err)
	_, err = s.AuthorizeSinkAttempt(ctx, req)
	require.True(t, errorx.IsCode(err, errorx.CodeResourceExhausted))
	release()
	for _, alter := range []func(*principal.Principal){
		func(v *principal.Principal) { v.PlatformAdmin = true },
		func(v *principal.Principal) { v.TenantID = trialUser },
		func(v *principal.Principal) { v.HomeTenantID = trialTenant },
		func(v *principal.Principal) { v.IssuedBy = "apigw" },
		func(v *principal.Principal) { v.Type = principal.TypeApp },
	} {
		bad := *p
		alter(&bad)
		_, err = s.AuthorizeSinkAttempt(principal.WithPrincipal(t.Context(), &bad), req)
		require.ErrorIs(t, err, catalog.ErrDenied)
	}
}
