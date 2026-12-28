package subscription

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

type grantRPC struct {
	grpc.ClientConnInterface
	response *iamv1.BatchCheckGrantsResponse
	req      *iamv1.BatchCheckGrantsRequest
}

func (g *grantRPC) Invoke(_ context.Context, method string, in, out any, _ ...grpc.CallOption) error {
	req, ok := in.(*iamv1.BatchCheckGrantsRequest)
	resp, okOut := out.(*iamv1.BatchCheckGrantsResponse)
	if !ok || !okOut || method != iamv1.InternalService_BatchCheckGrants_FullMethodName {
		return biz.ErrInvalid
	}
	g.req = req
	proto.Merge(resp, g.response)
	return nil
}

func TestStrongGrant(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(clock.Real().Now().UTC())
	ctx := t.Context()
	user := biz.Actor{Tenant: idgen.NewString(), ID: idgen.NewString()}
	row := &iamv1.GrantResult{
		CheckId: 1, Purpose: purpose, Allowed: true, Scope: iamv1.DataScope_DATA_SCOPE_ALL, PrincipalEpoch: 2, Uv: 1,
	}
	verdict := &iamv1.BatchCheckGrantsResponse{
		TenantId: user.Tenant, Enabled: true, TenantEpoch: 1, GrantEpoch: 3, TenantRevision: 1,
		Pv: 1, OrgTreeVersion: 1, CheckTime: timestamppb.New(clk.Now()), Results: []*iamv1.GrantResult{row},
	}
	rpc := &grantRPC{response: verdict}
	auth := Authority{Leases: iamclient.NewGrantLeases(iamclient.New(rpc), clk)}
	perms := []string{"rule:subscription:enable", "device:device:read", "data:property:read"}
	owner, err := auth.Check(ctx, user, perms)
	require.NoError(t, err)
	require.True(t, owner.Current())
	require.Equal(t, biz.Epochs{Tenant: 1, Principal: 2, Grant: 3}, owner.Actor.Epochs)
	require.Nil(t, rpc.req.GetChecks()[0].GetExpectedEpochs())
	_, err = auth.Check(ctx, owner.Actor, perms)
	require.NoError(t, err)
	require.Equal(t, int64(2), rpc.req.GetChecks()[0].GetExpectedEpochs().GetPrincipalEpoch())
	app := biz.Actor{Tenant: user.Tenant, ID: idgen.NewString(), App: true, AppRevision: 7, KeyRef: idgen.NewString()}
	row.AppRevision = app.AppRevision
	row.ExpireTime = timestamppb.New(clk.Now().Add(time.Hour))
	perms[0] = "rule:subscriptionGroup:pull"
	permit, err := auth.Check(ctx, app, perms)
	require.NoError(t, err)
	require.Equal(t, row.GetExpireTime().AsTime(), permit.Expires)
	require.Equal(t, app.KeyRef, rpc.req.GetChecks()[0].GetAccessKeyRef())
	require.Equal(t, app.AppRevision, rpc.req.GetChecks()[0].GetAppRevision())
	malformed := app
	malformed.Epochs.Tenant = 1
	_, err = auth.Check(ctx, malformed, perms)
	require.ErrorIs(t, err, biz.ErrDenied)
	row.Scope = iamv1.DataScope_DATA_SCOPE_SELF
	_, err = auth.Check(ctx, app, perms)
	require.ErrorIs(t, err, biz.ErrDenied)
	row.Scope = iamv1.DataScope_DATA_SCOPE_UNSPECIFIED
	row.Allowed = false
	_, err = auth.Check(ctx, app, perms)
	require.ErrorIs(t, err, biz.ErrDenied)
	row.CheckId = 2
	_, err = auth.Check(ctx, app, perms)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = checked(app, verdict, permit.Check)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = checked(app, nil, permit.Check)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	row.Scope = iamv1.DataScope_DATA_SCOPE_ALL
	row.CheckId, row.Allowed = 1, true
	permit, err = auth.Check(ctx, app, perms)
	require.NoError(t, err)
	mismatch := permit.Actor
	mismatch.Epochs.Grant++
	_, err = checked(mismatch, verdict, permit.Check)
	require.ErrorIs(t, err, biz.ErrDenied)
	clk.Advance(time.Second)
	_, err = checked(app, verdict, permit.Check)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestStorageGuards(t *testing.T) {
	t.Parallel()
	for _, seq := range []uint64{0, math.MaxUint64} {
		_, err := sequence(seq)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	_, err := reference(biz.Key{}, biz.Entry{})
	require.ErrorIs(t, err, biz.ErrInvalid)
	_, err = (&entryRow{}).build()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = (&entryRow{OwnerAuth: "bad", WireDigest: make([]byte, 32)}).build()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = (&leaseRow{Recipient: "{}", TokenHash: []byte{0}}).build()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = (&leaseRow{Recipient: "bad"}).build()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = (&groupRow{Apps: "bad"}).build()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	for _, r := range []subscriptionRow{{}, {Sources: "[]"}, {Sources: "[]", Fields: "[]"}} {
		_, err = r.build()
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	d := dispatch{}
	require.ErrorIs(t, d.validate(), biz.ErrUnavailable)
	d.WireDigest, d.OwnerAuth = make([]byte, 32), "{}"
	require.ErrorIs(t, d.validate(), biz.ErrUnavailable)
	require.Equal(t, 1, spanSize([]lost{{Position: 1, Cause: biz.GapAge}, {Position: 2, Cause: biz.GapCount}}))
	require.Equal(t, 1, spanSize([]lost{{Position: 1, Cause: biz.GapAge}, {Position: 3, Cause: biz.GapAge}}))
	store := &Store{Clock: clock.Real()}
	_, err = store.Resolve(t.Context(), biz.Key{}, biz.Entry{}, true)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	ev, err := store.Resolve(t.Context(), biz.Key{}, biz.Entry{Ready: true}, true)
	require.NoError(t, err)
	require.Equal(t, biz.GapAge, ev.Cause)
	_, err = store.authorize(t.Context(), biz.Key{}, biz.Entry{SourceAuth: "{}"}, true)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = store.authorize(t.Context(), biz.Key{}, biz.Entry{SourceAuth: "bad"}, true)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func FuzzSubscriptionEvent(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xfe, 0x80})
	f.Add(make([]byte, maxWire+1))
	f.Fuzz(func(t *testing.T, b []byte) {
		msg, err := parse(&mq.Message{Data: b})
		require.ErrorIs(t, err, biz.ErrInvalid)
		require.Nil(t, msg)
	})
}
