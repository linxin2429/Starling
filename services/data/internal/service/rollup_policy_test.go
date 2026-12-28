package service

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type policyRPC struct {
	*queryStorage
	svc     RollupPolicyService
	policy  rollup.Policy
	saved   rollup.Input
	listed  listing.Query
	deny    bool
	listErr error
}

func policyPrincipal(ctx context.Context, tenant uuid.UUID) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{
		ID: idgen.NewString(), Type: principal.TypeUser, TenantID: tenant.String(), DataScope: principal.ScopeAll,
	})
}

func newPolicyRPC(t *testing.T) (*policyRPC, context.Context) {
	t.Helper()
	base, _ := newQueryRPC(t)
	f := &policyRPC{queryStorage: base}
	f.policy = rollup.Policy{
		ID: idgen.New(), ProductID: f.product, Paths: []string{"Temp"}, State: rollup.Active, Enabled: true,
		Revision: 4, SeriesCount: 7, HourStart: f.ts.Truncate(time.Hour), DayStart: f.ts.Truncate(24 * time.Hour),
		LastPublishTime: f.ts, CreatedAt: f.ts, UpdatedAt: f.ts,
	}
	gate, err := (rollout.Config{Internal: f.tenant.String()}).Compile("prod")
	require.NoError(t, err)
	pager, err := pagination.NewPager(rand.Text()+rand.Text(), "")
	require.NoError(t, err)
	f.svc = RollupPolicyService{
		Policies: rollup.Policies{Internal: gate.Internal, Access: grant.Service{IAM: f}, Store: f, Products: f},
		Pager:    pager,
	}
	return f, policyPrincipal(t.Context(), f.tenant)
}

func (f *policyRPC) Check(_ context.Context, g grant.Snapshot) (grant.Snapshot, error) {
	if f.deny {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	g.UV, g.PV = 1, 1
	g.Epochs = grant.Epochs{Principal: 2, Tenant: 3, Grant: 4}
	g.Scope = query.Scope{DataScope: principal.ScopeAll, OrgTreeVersion: 5, RequireCurrent: true}
	return g, nil
}

func (f *policyRPC) Product(ctx context.Context, tenant, id uuid.UUID) (string, schema.Directory, error) {
	if tenant != f.tenant || id != f.product {
		return "", nil, biz.ErrUnavailable
	}
	dir, err := f.Directory(ctx, tenant, id)
	return "t", dir, err
}

func (f *policyRPC) GetPolicy(_ context.Context, tenant, id uuid.UUID) (rollup.Policy, error) {
	if tenant != f.tenant || id != f.policy.ID {
		return rollup.Policy{}, biz.ErrPermissionDenied
	}
	return f.policy, nil
}

func (f *policyRPC) ChangePolicy(_ context.Context, in rollup.Input) (rollup.Policy, error) {
	if in.Grant.TenantID != f.tenant {
		return rollup.Policy{}, biz.ErrUnavailable
	}
	f.saved = in
	if in.SetEnabled {
		f.policy.Enabled = in.Enabled
		if !in.Enabled {
			f.policy.State = rollup.Disabled
		}
	}
	f.policy.Revision++
	return f.policy, nil
}

func (f *policyRPC) ListPolicies(_ context.Context, tenant uuid.UUID, q listing.Query) ([]rollup.Policy, int64, error) {
	if tenant != f.tenant {
		return nil, 0, biz.ErrPermissionDenied
	}
	f.listed = q
	if q.Page.Offset > 0 {
		return []rollup.Policy{f.policy}, 2, f.listErr
	}
	another := f.policy
	another.ID, another.ProductID = idgen.New(), idgen.New()
	return []rollup.Policy{another, f.policy}, 2, f.listErr
}

func TestRollupPolicyRPCRevert(t *testing.T) {
	t.Parallel()
	f, ctx := newPolicyRPC(t)
	create := &datav1.CreateRollupPolicyRequest{RollupPolicy: &datav1.RollupPolicy{
		Product: "products/" + f.product.String(), Enabled: new(true), PropertyPaths: []string{"Temp"},
	}}
	_, err := f.svc.CreateRollupPolicy(policyPrincipal(ctx, idgen.New()), create)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	require.Zero(t, f.saved)
	p, err := f.svc.CreateRollupPolicy(ctx, create)
	require.NoError(t, err)
	require.Equal(t, "rollupPolicies/"+f.policy.ID.String(), p.Name)
	require.Equal(t, f.tenant, f.saved.Grant.TenantID)
	require.ElementsMatch(t, []string{"data:rollupPolicy:create", grant.Device, grant.Property}, f.saved.Grant.Permissions)
	require.Equal(t, "t", f.saved.Key)
	require.Equal(t, datav1.RollupPolicy_STATE_ACTIVE, p.State)
	require.Equal(t, f.ts, p.LastPublishTime.AsTime())
	require.Equal(t, aip.Etag(f.policy.Revision), p.Etag)

	change := &datav1.UpdateRollupPolicyRequest{RollupPolicy: p, UpdateMask: &fieldmaskpb.FieldMask{
		Paths: []string{"enabled", "property_paths"},
	}}
	_, err = f.svc.UpdateRollupPolicy(ctx, change)
	require.NoError(t, err)
	require.Equal(t, p.Revision, f.saved.ExpectedRevision)
	require.True(t, f.saved.ReplacePaths)
	f.svc.Policies.Internal = (rollout.Gate{}).Internal
	_, err = f.svc.CreateRollupPolicy(ctx, create)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = f.svc.UpdateRollupPolicy(ctx, change)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	get := &datav1.GetRollupPolicyRequest{Name: p.Name}
	snapshot, err := f.svc.GetRollupPolicy(ctx, get)
	require.NoError(t, err)
	require.True(t, snapshot.GetEnabled())
	change.UpdateMask.Paths = []string{"enabled"}
	change.RollupPolicy = &datav1.RollupPolicy{Name: p.Name, Enabled: new(false), Etag: snapshot.Etag}
	stopped, err := f.svc.UpdateRollupPolicy(ctx, change)
	require.NoError(t, err)
	require.False(t, stopped.GetEnabled())
	require.Equal(t, datav1.RollupPolicy_STATE_DISABLED, stopped.State)
	require.Equal(t, []string{"data:rollupPolicy:update"}, f.saved.Grant.Permissions)
	f.deny = true
	_, err = f.svc.GetRollupPolicy(ctx, get)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = f.svc.UpdateRollupPolicy(ctx, change)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}

func TestRollupPolicyRPCRejectInvalidInput(t *testing.T) {
	t.Parallel()
	f, ctx := newPolicyRPC(t)
	name := "rollupPolicies/" + f.policy.ID.String()
	for _, req := range []*datav1.CreateRollupPolicyRequest{
		{RequestId: idgen.NewString()},
		{RollupPolicy: &datav1.RollupPolicy{Name: name}},
		{RollupPolicy: &datav1.RollupPolicy{Product: name}},
	} {
		_, err := f.svc.CreateRollupPolicy(ctx, req)
		require.Error(t, err)
	}
	for _, req := range []*datav1.UpdateRollupPolicyRequest{
		{RequestId: idgen.NewString()},
		{},
		{RollupPolicy: &datav1.RollupPolicy{Name: name, Product: name}},
		{RollupPolicy: &datav1.RollupPolicy{Name: name, Etag: "bad"}},
		{RollupPolicy: &datav1.RollupPolicy{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"name"}}},
		{RollupPolicy: &datav1.RollupPolicy{Name: name}},
	} {
		_, err := f.svc.UpdateRollupPolicy(ctx, req)
		require.Error(t, err)
	}
	require.Zero(t, f.saved)
	_, err := f.svc.GetRollupPolicy(ctx, &datav1.GetRollupPolicyRequest{Name: "other"})
	require.Error(t, err)
}

func TestRollupPolicyRPCListAfterRevert(t *testing.T) {
	t.Parallel()
	f, ctx := newPolicyRPC(t)
	f.svc.Policies.Internal = nil
	r := &datav1.ListRollupPoliciesRequest{Filter: "enabled=true", PageSize: 1, OrderBy: "create_time desc"}
	list, err := f.svc.ListRollupPolicies(ctx, r)
	require.NoError(t, err)
	require.EqualValues(t, 2, list.TotalSize)
	require.Len(t, list.RollupPolicies, 1)
	require.NotEmpty(t, list.NextPageToken)
	r.PageToken = list.NextPageToken
	list, err = f.svc.ListRollupPolicies(ctx, r)
	require.NoError(t, err)
	require.Empty(t, list.NextPageToken)
	require.Equal(t, "rollupPolicies/"+f.policy.ID.String(), list.RollupPolicies[0].Name)
	for _, tenant := range []uuid.UUID{f.tenant, idgen.New()} {
		_, err = f.svc.ListRollupPolicies(policyPrincipal(ctx, tenant), r)
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	}

	r = &datav1.ListRollupPoliciesRequest{Filter: `product="products/` + f.product.String() + `" AND enabled=true`}
	_, err = f.svc.ListRollupPolicies(ctx, r)
	require.NoError(t, err)
	require.Len(t, f.listed.Filter, 2)
	require.Equal(t, f.product.String(), f.listed.Filter[0].Value)
	for _, invalid := range []*datav1.ListRollupPoliciesRequest{
		{Filter: "enabled=yes"},
		{Filter: "product=wrong"},
		{Filter: "bad=false"},
		{Filter: strings.Repeat("x", 1025)},
		{OrderBy: "unknown"},
	} {
		_, err = f.svc.ListRollupPolicies(ctx, invalid)
		require.Error(t, err)
	}
	f.listErr = biz.ErrUnavailable
	_, err = f.svc.ListRollupPolicies(ctx, r)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.deny = true
	_, err = f.svc.ListRollupPolicies(ctx, r)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}
