package authz

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

func TestNewScopeFilter(t *testing.T) {
	t.Parallel()
	orgs := []string{"o1"}
	tests := []struct {
		name string
		p    *principal.Principal
		want ScopeFilter
		code errorx.Code
	}{
		{name: "nil", code: errorx.CodeUnauthenticated},
		{
			name: "all", p: &principal.Principal{Type: principal.TypeUser, TenantID: "t1", DataScope: principal.ScopeAll},
			want: ScopeFilter{TenantID: "t1", Unrestricted: true},
		},
		{
			name: "org_and_below",
			p: &principal.Principal{
				Type: principal.TypeUser, TenantID: "t1", DataScope: principal.ScopeOrgAndBelow, OrgIDs: orgs,
			},
			want: ScopeFilter{TenantID: "t1", OrgIDs: orgs, IncludeSubOrgs: true},
		},
		{
			name: "org",
			p:    &principal.Principal{Type: principal.TypeApp, TenantID: "t1", DataScope: principal.ScopeOrg, OrgIDs: orgs},
			want: ScopeFilter{TenantID: "t1", OrgIDs: orgs},
		},
		{
			name: "custom",
			p: &principal.Principal{
				Type: principal.TypeUser, TenantID: "t1", DataScope: principal.ScopeCustom, OrgIDs: []string{"o1", "o9"},
			},
			want: ScopeFilter{TenantID: "t1", OrgIDs: []string{"o1", "o9"}},
		},
		{
			name: "self",
			p:    &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: "t1", DataScope: principal.ScopeSelf},
			want: ScopeFilter{TenantID: "t1", CreatorID: "user:u1"},
		},
		{
			name: "unspecified_fail_closed", p: &principal.Principal{Type: principal.TypeUser, TenantID: "t1"},
			want: ScopeFilter{TenantID: "t1"},
		},
		{
			name: "missing_tenant", p: &principal.Principal{Type: principal.TypeUser, DataScope: principal.ScopeAll},
			code: errorx.CodePermissionDenied,
		},
		{
			name: "platform_admin", p: &principal.Principal{Type: principal.TypeUser, PlatformAdmin: true, TenantID: "t3"},
			want: ScopeFilter{TenantID: "t3", Unrestricted: true},
		},
		{
			name: "service", p: &principal.Principal{Type: principal.TypeService},
			want: ScopeFilter{Unrestricted: true},
		},
		{
			name: "device", p: &principal.Principal{Type: principal.TypeDevice, TenantID: "t1", DataScope: principal.ScopeAll},
			want: ScopeFilter{TenantID: "t1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := NewScopeFilter(tt.p)
			if tt.code != errorx.CodeOK {
				assert.Equal(t, tt.code, errorx.CodeOf(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestScopeFilterAllows(t *testing.T) {
	t.Parallel()
	res := Resource{TenantID: "t1", OrgPath: []string{"root", "east", "shanghai"}, CreatorID: "user:u1"}
	noOrg := Resource{TenantID: "t1", CreatorID: "user:u2"}
	tests := []struct {
		name    string
		f       ScopeFilter
		r       Resource
		want    bool
		denyAll bool
	}{
		{name: "zero_value", f: ScopeFilter{}, r: res, denyAll: true},
		{name: "all", f: ScopeFilter{TenantID: "t1", Unrestricted: true}, r: res, want: true},
		{name: "all_other_tenant", f: ScopeFilter{TenantID: "t2", Unrestricted: true}, r: res},
		{name: "platform_any_tenant", f: ScopeFilter{Unrestricted: true}, r: res, want: true},
		{name: "org_direct", f: ScopeFilter{TenantID: "t1", OrgIDs: []string{"shanghai"}}, r: res, want: true},
		{name: "org_parent_not_below", f: ScopeFilter{TenantID: "t1", OrgIDs: []string{"east"}}, r: res},
		{
			name: "org_and_below", f: ScopeFilter{TenantID: "t1", OrgIDs: []string{"east"}, IncludeSubOrgs: true},
			r: res, want: true,
		},
		{
			name: "org_and_below_sibling", f: ScopeFilter{TenantID: "t1", OrgIDs: []string{"west"}, IncludeSubOrgs: true},
			r: res,
		},
		{name: "org_resource_without_org", f: ScopeFilter{TenantID: "t1", OrgIDs: []string{"east"}}, r: noOrg},
		{name: "self", f: ScopeFilter{TenantID: "t1", CreatorID: "user:u1"}, r: res, want: true},
		{name: "self_other", f: ScopeFilter{TenantID: "t1", CreatorID: "user:u1"}, r: noOrg},
		{name: "no_scope", f: ScopeFilter{TenantID: "t1"}, r: res, denyAll: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.f.Allows(tt.r))
			assert.Equal(t, tt.denyAll, tt.f.MatchesNothing())
		})
	}
}

func TestScopeFilterFrom(t *testing.T) {
	t.Parallel()
	_, err := ScopeFilterFrom(context.Background())
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	ctx := principal.WithPrincipal(context.Background(),
		&principal.Principal{Type: principal.TypeUser, TenantID: "t1", DataScope: principal.ScopeAll})
	f, err := ScopeFilterFrom(ctx)
	require.NoError(t, err)
	assert.True(t, f.Unrestricted)
}

func TestCheckTenant(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		p      *principal.Principal
		tenant string
		code   errorx.Code
		reason string
	}{
		{name: "same", p: user("t1"), tenant: "t1"},
		{
			name: "mismatch", p: user("t1"), tenant: "t2",
			code: errorx.CodePermissionDenied, reason: errorx.ReasonTenantMismatch,
		},
		{name: "nil", tenant: "t1", code: errorx.CodeUnauthenticated},
		{name: "empty_tenant", p: user("t1"), code: errorx.CodeInvalidArgument},
		{
			name: "user_without_tenant", p: user(""), tenant: "t1", code: errorx.CodePermissionDenied,
			reason: errorx.ReasonTenantMismatch,
		},
		{
			name: "platform_admin_global", p: &principal.Principal{Type: principal.TypeUser, PlatformAdmin: true},
			tenant: "t9",
		},
		{
			name: "platform_admin_bound", p: &principal.Principal{Type: principal.TypeUser, PlatformAdmin: true, TenantID: "t1"},
			tenant: "t2", code: errorx.CodePermissionDenied, reason: errorx.ReasonTenantMismatch,
		},
		{name: "service_global", p: &principal.Principal{Type: principal.TypeService}, tenant: "t9"},
		{
			name: "app_flag_ignored", p: &principal.Principal{Type: principal.TypeApp, PlatformAdmin: true},
			tenant: "t9", code: errorx.CodePermissionDenied, reason: errorx.ReasonTenantMismatch,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := CheckTenant(tt.p, tt.tenant)
			assert.Equal(t, tt.code, errorx.CodeOf(err))
			if tt.reason != "" {
				assert.Equal(t, tt.reason, errorx.ReasonOf(err))
				assert.ErrorIs(t, err, ErrTenantMismatch)
			}
			ctx := context.Background()
			if tt.p != nil {
				ctx = principal.WithPrincipal(ctx, tt.p)
			}
			assert.Equal(t, tt.code, errorx.CodeOf(CheckTenantContext(ctx, tt.tenant)))
		})
	}
}

func TestTenantFrom(t *testing.T) {
	t.Parallel()
	_, err := TenantFrom(context.Background())
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = TenantFrom(principal.WithPrincipal(context.Background(), user("")))
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	tid, err := TenantFrom(principal.WithPrincipal(context.Background(), user("t1")))
	require.NoError(t, err)
	assert.Equal(t, "t1", tid)
}
