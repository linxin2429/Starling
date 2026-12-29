//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// TestCatalogResourceGrantInternalOnly 确认租户管理员的资源授权通配不能用于内部解析接口。
func TestCatalogResourceGrantInternalOnly(t *testing.T) {
	e := startServer(t)
	x := newTenantITEnv(t, e)
	newUserITFixture(e, x.normal).templateRole(t, biz.TemplateTenantAdmin)
	dataCtx := x.service(t, e.data, "data")
	roles, err := x.internal.ResolveRolePermissions(dataCtx, &iamv1.ResolveRolePermissionsRequest{
		TenantId: x.normal.String(), Role: biz.TemplateTenantAdmin,
	})
	require.NoError(t, err)
	require.Contains(t, roles.GetPermissions(), "iam:resourceGrant:*")
	req := &iamv1.ResolveResourceGrantsRequest{
		TenantId: x.normal.String(), Subject: "user:" + idgen.NewString(), ResourceType: "device.iot/DeviceGroup",
	}
	for _, typ := range []principal.Type{principal.TypeUser, principal.TypeApp} {
		ctx := roleITToken(t, e, typ, x.normal, biz.TemplateTenantAdmin)
		_, err := x.internal.ResolveResourceGrants(ctx, req)
		assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err), typ)
	}

	// data 可解析角色但没有解析资源授权的权限。rogue 有核验公钥，未登记为调用方。
	for name, ctx := range map[string]context.Context{"data": dataCtx, "rogue": x.service(t, e.rogue, "rogue")} {
		_, err := x.internal.ResolveResourceGrants(ctx, req)
		require.Equal(t, errorx.CodePermissionDenied, roleITCode(err), name)
		assert.Equal(t, "iam:resourceGrant:resolve", grpcx.FromError(err).Metadata()["permission"], name)
	}
}
