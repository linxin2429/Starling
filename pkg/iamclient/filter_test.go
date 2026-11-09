package iamclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

func TestExpandFilter(t *testing.T) {
	t.Parallel()
	src := &fakeExpander{version: 1}
	e := NewOrgExpander(src)
	ctx := context.Background()

	below := authz.ScopeFilter{TenantID: "t1", OrgIDs: []string{"east"}, IncludeSubOrgs: true}
	got, err := e.ExpandFilter(ctx, below)
	require.NoError(t, err)
	assert.Equal(t, authz.ScopeFilter{TenantID: "t1", OrgIDs: []string{"east", "sub"}}, got)
	assert.True(t, got.Allows(authz.Resource{TenantID: "t1", OrgPath: []string{"sub"}}), "下级部门可见")

	for _, f := range []authz.ScopeFilter{
		{TenantID: "t1", Unrestricted: true},
		{TenantID: "t1", OrgIDs: []string{"east"}},
		{TenantID: "t1", IncludeSubOrgs: true},
		{TenantID: "t1", CreatorID: "user:u1"},
	} {
		got, err := e.ExpandFilter(ctx, f)
		require.NoError(t, err)
		assert.Equal(t, f, got, "其他过滤条件原样返回")
	}
	assert.Equal(t, 1, src.count())

	src.err = errorx.Unavailable(errorx.ReasonUnavailable, "x")
	_, err = e.ExpandFilter(ctx, authz.ScopeFilter{TenantID: "t2", OrgIDs: []string{"x"}, IncludeSubOrgs: true})
	require.Error(t, err)
}
