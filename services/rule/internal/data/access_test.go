package data

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type accessGrantConn struct {
	grpc.ClientConnInterface

	t      *testing.T
	tenant string
	clk    *clock.Fake
	calls  []*iamv1.BatchCheckGrantsRequest
	hook   func(*iamv1.BatchCheckGrantsResponse)
	err    error
}

func (c *accessGrantConn) Invoke(ctx context.Context, method string, req, out any, _ ...grpc.CallOption) error {
	checkAccessService(ctx, c.t)
	assert.Equal(c.t, iamv1.InternalService_BatchCheckGrants_FullMethodName, method)
	q := req.(*iamv1.BatchCheckGrantsRequest)
	c.calls = append(c.calls, q)
	assert.Equal(c.t, c.tenant, q.GetTenantId())
	if c.err != nil {
		return c.err
	}
	r := out.(*iamv1.BatchCheckGrantsResponse)
	r.Enabled, r.TenantId, r.TenantRevision = true, q.GetTenantId(), 1
	r.TenantEpoch, r.GrantEpoch, r.Pv, r.OrgTreeVersion = 2, 3, 4, 5
	r.CheckTime = timestamppb.New(c.clk.Now())
	for _, check := range q.GetChecks() {
		r.Results = append(r.Results, &iamv1.GrantResult{
			CheckId: check.GetCheckId(), Purpose: check.GetPurpose(), Allowed: true, PrincipalEpoch: 6, Uv: 7,
			AppRevision: check.GetAppRevision(), Scope: iamv1.DataScope_DATA_SCOPE_ALL,
		})
	}
	if c.hook != nil {
		c.hook(r)
	}
	return nil
}

func newAccessGrants(t *testing.T) (*Access, *accessGrantConn, catalog.Check) {
	t.Helper()
	c := &accessGrantConn{t: t, tenant: idgen.NewString(), clk: clock.NewFake(time.Unix(1800000000, 0))}
	a := &Access{Leases: iamclient.NewGrantLeases(iamclient.New(c), c.clk)}
	check := catalog.Check{Grant: workflow.Grant{
		ID: idgen.NewString(), AuthorizerID: idgen.NewString(), PrincipalType: "USER", Creator: "stale",
		Permissions: []string{"rule:rule:publish"},
	}}
	return a, c, check
}

func TestAccessGrantPrincipal(t *testing.T) {
	a, c, check := newAccessGrants(t)
	check.Grant.TenantEpoch, check.Grant.GrantEpoch, check.Grant.PrincipalEpoch = 2, 3, 6
	app := catalog.Check{Grant: workflow.Grant{
		ID: idgen.NewString(), AuthorizerID: idgen.NewString(), PrincipalType: "APP", Creator: "old",
		Permissions: []string{"rule:subscriptionGroup:pull"},
	}, AccessKey: idgen.NewString(), AppRevision: 12}
	department := idgen.NewString()
	c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
		r.Results[0].Scope = iamv1.DataScope_DATA_SCOPE_SELF
		r.Results[1].Scope = iamv1.DataScope_DATA_SCOPE_CUSTOM
		r.Results[1].DepartmentIds = []string{department}
	}
	got, lease, err := a.Check(scopeTokenContext(t), c.tenant, []catalog.Check{check, app})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.True(t, lease.Valid())
	assert.True(t, lease.CanDispatch())
	assert.Equal(t, "user:"+check.Grant.AuthorizerID, got[0].Creator)
	assert.Equal(t, int64(5), got[0].OrgTreeVersion)
	assert.Empty(t, got[1].Creator)
	assert.Equal(t, []string{department}, got[1].DepartmentIDs)
	assert.Equal(t, app.Grant.ID, got[1].ID)
	q := c.calls[0].GetChecks()
	assert.Equal(t, int64(6), q[0].GetExpectedEpochs().GetPrincipalEpoch())
	assert.Equal(t, app.AccessKey, q[1].GetAccessKeyRef())
	assert.Nil(t, q[1].GetExpectedEpochs())
	c.clk.Advance(iamclient.GrantTimeout)
	assert.True(t, lease.Valid())
	assert.False(t, lease.CanDispatch())
	a.Leases.Handlers()[0].Reset()
	assert.False(t, lease.Valid())
}

func TestAccessGrantSplit(t *testing.T) {
	a, c, check := newAccessGrants(t)
	check.RequireAll = true
	batch := slices.Repeat([]catalog.Check{check}, 100)
	last := &batch[99].Grant
	last.Permissions = []string{"rule:rule:read0"}
	for i := range 65 {
		last.Permissions = append(last.Permissions, fmt.Sprintf("rule:rule:read%d", i))
	}
	original := slices.Clone(last.Permissions)
	got, lease, err := a.Check(scopeTokenContext(t), c.tenant, batch)
	require.NoError(t, err)
	require.Len(t, got, 100)
	require.Len(t, c.calls, 2)
	require.Len(t, c.calls[0].GetChecks(), 100)
	require.Len(t, c.calls[1].GetChecks(), 1)
	assert.Len(t, c.calls[0].GetChecks()[99].GetRequiredPermissions(), 64)
	assert.Len(t, c.calls[1].GetChecks()[0].GetRequiredPermissions(), 1)
	assert.Equal(t, original, got[99].Permissions)
	assert.Equal(t, original, last.Permissions)
	assert.True(t, lease.CanDispatch())
	c.clk.Advance(iamclient.GrantLifetime)
	assert.False(t, lease.Valid())
}

func TestAccessGrantRejectChangedBatch(t *testing.T) {
	for _, change := range []string{"tenant", "identity", "invalidated", "expired"} {
		t.Run(change, func(t *testing.T) {
			a, c, check := newAccessGrants(t)
			c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
				if len(c.calls) < 2 {
					return
				}
				switch change {
				case "tenant":
					r.OrgTreeVersion++
				case "identity":
					r.Results[0].PrincipalEpoch++
				case "expired":
					c.clk.Advance(iamclient.GrantLifetime)
				case "invalidated":
					a.Leases.Handlers()[0].Reset()
				}
			}
			got, lease, err := a.Check(scopeTokenContext(t), c.tenant, slices.Repeat([]catalog.Check{check}, 101))
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
			assert.Nil(t, got)
			assert.Nil(t, lease)
		})
	}
}

func TestAccessGrantDenied(t *testing.T) {
	a, c, check := newAccessGrants(t)
	ctx := scopeTokenContext(t)
	deny := func(checks ...catalog.Check) {
		t.Helper()
		g, l, err := a.Check(ctx, c.tenant, checks)
		require.Error(t, err)
		assert.Nil(t, g)
		assert.Nil(t, l)
	}
	deny()
	deny(catalog.Check{})
	c.err = errors.New("断链")
	_, _, err := a.Check(ctx, c.tenant, []catalog.Check{check})
	require.ErrorIs(t, err, c.err)
	c.err = nil
	c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
		r.Results[0].Scope = iamv1.DataScope_DATA_SCOPE_UNSPECIFIED
		r.Results[0].Allowed = false
	}
	deny(check)
	c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
		r.Results[0].Scope = iamv1.DataScope_DATA_SCOPE_SELF
	}
	check.RequireAll = true
	deny(check)
	check.RequireAll = false
	check.Grant.PrincipalType = "APP"
	check.AccessKey, check.AppRevision = idgen.NewString(), 1
	grants, lease, err := a.Check(ctx, c.tenant, []catalog.Check{check})
	require.NoError(t, err)
	assert.True(t, lease.Valid())
	require.Len(t, grants, 1)
	assert.Equal(t, "app:"+check.Grant.AuthorizerID, grants[0].Creator)
	c.hook = nil
	check.Grant.TenantEpoch, check.Grant.GrantEpoch, check.Grant.PrincipalEpoch = 2, 3, 17
	deny(check)
}

func rejectOrigin(r *iamv1.GrantResult) {
	r.Allowed = false
	r.Scope = iamv1.DataScope_DATA_SCOPE_UNSPECIFIED
}

func TestAccessOriginsMixed(t *testing.T) {
	a, c, base := newAccessGrants(t)
	checks := slices.Repeat([]catalog.Check{base}, 4)
	for i := range checks {
		checks[i].Grant.AuthorizerID = idgen.NewString()
	}
	checks[1].RequireAll = true
	checks[0].Grant.Permissions = nil
	for i := range 65 {
		checks[0].Grant.Permissions = append(checks[0].Grant.Permissions, fmt.Sprintf("rule:rule:read%d", i))
	}
	c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
		if len(c.calls) == 1 {
			rejectOrigin(r.Results[0])
			r.Results[2].Scope = iamv1.DataScope_DATA_SCOPE_SELF
		}
		r.Results[len(r.Results)-1].Scope = iamv1.DataScope_DATA_SCOPE_SELF
	}
	got, lease, err := a.CheckOrigins(scopeTokenContext(t), c.tenant, checks)
	require.NoError(t, err)
	require.Equal(t, []bool{false, false, true, true}, got)
	require.True(t, lease.CanDispatch())
	require.Len(t, c.calls, 2)
	require.Len(t, c.calls[0].GetChecks(), 5)
	require.Len(t, c.calls[1].GetChecks(), 2)
	for i, q := range c.calls[1].GetChecks() {
		require.Equal(t, checks[i+2].Grant.AuthorizerID, q.GetAuthorizerId())
	}
	a.Leases.Handlers()[0].Reset()
	require.False(t, lease.Valid())
}

func TestAccessOriginsBatches(t *testing.T) {
	a, c, check := newAccessGrants(t)
	checks := slices.Repeat([]catalog.Check{check}, 101)
	checks[100].Grant.AuthorizerID = idgen.NewString()
	got, lease, err := a.CheckOrigins(scopeTokenContext(t), c.tenant, checks)
	require.NoError(t, err)
	require.Equal(t, slices.Repeat([]bool{true}, 101), got)
	require.True(t, lease.Valid())
	require.Len(t, c.calls, 2)
	c.calls = nil
	c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
		if len(c.calls) == 2 {
			rejectOrigin(r.Results[0])
		}
	}
	got, lease, err = a.CheckOrigins(scopeTokenContext(t), c.tenant, checks)
	require.NoError(t, err)
	require.Equal(t, append(slices.Repeat([]bool{true}, 100), false), got)
	require.True(t, lease.Valid())
	require.Len(t, c.calls, 3)
	require.Len(t, c.calls[2].GetChecks(), 100)
}

func TestAccessOriginsDenied(t *testing.T) {
	for _, denial := range []string{"permission", "require_all", "tenant_disabled"} {
		t.Run(denial, func(t *testing.T) {
			a, c, check := newAccessGrants(t)
			check.RequireAll = true
			c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
				switch denial {
				case "permission":
					rejectOrigin(r.Results[0])
				case "require_all":
					r.Results[0].Scope = iamv1.DataScope_DATA_SCOPE_SELF
				case "tenant_disabled":
					r.Enabled = false
					rejectOrigin(r.Results[0])
				}
			}
			got, lease, err := a.CheckOrigins(scopeTokenContext(t), c.tenant, []catalog.Check{check})
			require.NoError(t, err)
			require.Equal(t, []bool{false}, got)
			require.Nil(t, lease)
			require.Len(t, c.calls, 1)
		})
	}
}

func TestAccessOriginsUnknown(t *testing.T) {
	for _, reason := range []string{
		"no checks", "permissions", "broadcast", "timeout", "missing", "changed tenant", "changed principal", "network",
	} {
		t.Run(reason, func(t *testing.T) {
			a, c, check := newAccessGrants(t)
			checks := slices.Repeat([]catalog.Check{check}, 101)
			switch reason {
			case "no checks":
				checks = nil
			case "permissions":
				checks[0].Grant.Permissions = nil
			case "network":
				c.err = errors.New("断链")
			}
			c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
				if len(c.calls) != 2 {
					return
				}
				switch reason {
				case "broadcast":
					rejectOrigin(r.Results[0])
					a.Leases.Handlers()[0].Reset()
				case "timeout":
					rejectOrigin(r.Results[0])
					c.clk.Advance(iamclient.GrantTimeout)
				case "missing":
					r.Results = nil
				case "changed tenant":
					r.OrgTreeVersion++
				case "changed principal":
					r.Results[0].PrincipalEpoch++
				}
			}
			got, lease, err := a.CheckOrigins(scopeTokenContext(t), c.tenant, checks)
			require.Error(t, err)
			require.NotErrorIs(t, err, catalog.ErrDenied)
			require.Nil(t, lease)
			require.Nil(t, got)
		})
	}
}

func TestAccessOriginsRetryInvalidated(t *testing.T) {
	for _, cause := range []string{"scope", "broadcast"} {
		t.Run(cause, func(t *testing.T) {
			a, c, base := newAccessGrants(t)
			checks := []catalog.Check{base, base}
			checks[1].Grant.AuthorizerID = idgen.NewString()
			c.hook = func(r *iamv1.BatchCheckGrantsResponse) {
				if len(c.calls) == 1 || cause == "scope" {
					rejectOrigin(r.Results[0])
					return
				}
				a.Leases.Handlers()[0].Reset()
			}
			got, lease, err := a.CheckOrigins(scopeTokenContext(t), c.tenant, checks)
			require.Error(t, err)
			require.NotErrorIs(t, err, catalog.ErrDenied)
			require.Nil(t, lease)
			require.Nil(t, got)
			require.Len(t, c.calls, 2)
		})
	}
}

func TestAccessGrantDecision(t *testing.T) {
	a, c, check := newAccessGrants(t)
	ctx := scopeTokenContext(t)
	c.hook = func(r *iamv1.BatchCheckGrantsResponse) { rejectOrigin(r.Results[0]) }
	_, _, err := a.Check(ctx, c.tenant, []catalog.Check{check})
	require.ErrorIs(t, err, catalog.ErrDenied)
	a.Leases = nil
	_, _, err = a.Check(ctx, c.tenant, []catalog.Check{check})
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
}
