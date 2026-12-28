package sink

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type grantRPC struct {
	grpc.ClientConnInterface
	at       time.Time
	grant    *iamv1.GrantResult
	expected *iamv1.GrantEpochs
}

func (c *grantRPC) Invoke(_ context.Context, _ string, args, reply any, _ ...grpc.CallOption) error {
	in, ok := args.(*iamv1.BatchCheckGrantsRequest)
	out, valid := reply.(*iamv1.BatchCheckGrantsResponse)
	if !ok || !valid || len(in.GetChecks()) != 1 {
		return biz.ErrDenied
	}
	check := in.GetChecks()[0]
	if len(check.GetRequiredPermissions()) != 1 || check.GetRequiredPermissions()[0] != "rule:sink:testConnection" {
		return biz.ErrDenied
	}
	c.expected = check.GetExpectedEpochs()
	out.TenantId, out.Enabled, out.TenantEpoch, out.GrantEpoch = in.GetTenantId(), true, 1, 3
	out.TenantRevision, out.Pv, out.OrgTreeVersion = 1, 2, 3
	out.CheckTime = timestamppb.New(c.at)
	out.Results = []*iamv1.GrantResult{c.grant}
	return nil
}

func TestProbeAuthorization(t *testing.T) {
	now := time.Date(2026, time.December, 31, 12, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)
	rpc := &grantRPC{at: now, grant: &iamv1.GrantResult{
		CheckId: 1, Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS, Allowed: true,
		PrincipalEpoch: 2, Uv: 3, Scope: iamv1.DataScope_DATA_SCOPE_ALL,
	}}
	authorizer := IAM{Leases: iamclient.NewGrantLeases(iamclient.New(rpc), clk)}
	a := biz.Actor{Tenant: idgen.NewString(), User: idgen.NewString(), All: true}
	ctx := t.Context()
	ep, check, err := authorizer.Check(ctx, a, Epochs{})
	require.NoError(t, err)
	require.Equal(t, Epochs{TenantEpoch: 1, PrincipalEpoch: 2, GrantEpoch: 3}, ep)
	require.Nil(t, rpc.expected)
	require.True(t, check())
	clk.Advance(time.Second)
	require.False(t, check())
	_, check, err = authorizer.Check(ctx, a, ep)
	require.NoError(t, err)
	require.True(t, check())
	require.Equal(t, ep.GrantEpoch, rpc.expected.GetGrantEpoch())
	rpc.grant.Scope = iamv1.DataScope_DATA_SCOPE_SELF
	_, _, err = authorizer.Check(ctx, a, ep)
	require.ErrorIs(t, err, biz.ErrDenied)
	rpc.grant.PrincipalEpoch++
	_, _, err = authorizer.Check(ctx, a, ep)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	rpc.grant.Allowed = false
	rpc.grant.Scope = iamv1.DataScope_DATA_SCOPE_UNSPECIFIED
	_, _, err = authorizer.Check(ctx, a, ep)
	require.ErrorIs(t, err, biz.ErrDenied)
}

func TestGroupPressure(t *testing.T) {
	now := time.Date(2026, time.December, 31, 12, 0, 0, 0, time.UTC)
	var h publishHealth
	observe := func(result string, d time.Duration, want bool) {
		t.Helper()
		var turn publishTurn
		turn.observe(result)
		h.update(&turn, now.Add(d))
		require.Equal(t, want, h.degraded)
	}
	observe("target_full", 0, false)
	observe("timeout", 0, false)
	observe("error", 9*time.Second, false)
	observe("timeout", 10*time.Second, true)
	observe("ok", 11*time.Second, false)
	observe("stream_full", 12*time.Second, true)
	observe("", 13*time.Second, true)
	observe("ok", 14*time.Second, false)
}

func TestStreamHeadroom(t *testing.T) {
	info := &jetstream.StreamInfo{Config: jetstream.StreamConfig{
		Retention: jetstream.WorkQueuePolicy,
		Discard:   jetstream.DiscardNew, DiscardNewPerSubject: true, MaxBytes: 10, MaxMsgs: -1,
	}}
	require.True(t, streamAvailable(info))
	info.Config.Sealed = true
	require.False(t, streamAvailable(info))
	info.Config.Sealed = false
	info.State.Bytes = 5
	require.False(t, streamAvailable(info))
	info.State.Bytes = 4
	info.Config.MaxMsgs = 5
	info.State.Msgs = 2
	require.True(t, streamAvailable(info))
	info.State.Msgs = 3
	require.False(t, streamAvailable(info))
}
