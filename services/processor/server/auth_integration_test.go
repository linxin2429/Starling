//go:build integration

package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 由测试签发方发出令牌，经过完整 gRPC 拦截器链验证三个方法的主体范围与产品归属。
func (f *flow) checkAccess(t *testing.T) {
	name := "products/" + f.product.String() + "/processorScriptCircuit"
	tenant, home, uid := f.tenant.String(), idgen.NewString(), idgen.NewString()
	for _, tc := range []*struct {
		title string
		user  principal.Principal
		want  errorx.Code
	}{
		{"租户管理员", principal.Principal{
			Type: principal.TypeUser, ID: uid, TenantID: tenant, Roles: []string{"tenant_admin"},
		}, errorx.CodePermissionDenied},
		{"应用主体", principal.Principal{
			Type: principal.TypeApp, ID: uid, TenantID: tenant, Scopes: []string{"processor:scriptCircuit:open"},
		}, errorx.CodePermissionDenied},
		{"服务主体", principal.Principal{Type: principal.TypeService, ID: "apigw"}, errorx.CodePermissionDenied},
		{"未指定目标租户", principal.Principal{
			Type: principal.TypeUser, ID: uid, PlatformAdmin: true, TenantID: home,
		}, errorx.CodeNotFound},
		{"指定其他租户", principal.Principal{
			Type: principal.TypeUser, ID: uid, PlatformAdmin: true, TenantID: idgen.NewString(), HomeTenantID: home,
		}, errorx.CodeNotFound},
		{"指定产品所属租户", principal.Principal{
			Type: principal.TypeUser, ID: uid, PlatformAdmin: true, TenantID: tenant, HomeTenantID: home,
		}, errorx.CodeOK},
	} {
		t.Run(tc.title, func(t *testing.T) {
			token, _, err := f.signer.Issue(&tc.user)
			require.NoError(t, err)
			ctx := principal.WithToken(t.Context(), token)
			check := func(err error) {
				t.Helper()
				require.Equal(t, tc.want, errorx.CodeOf(err), "%v", err)
				if tc.want == errorx.CodeNotFound {
					require.Equal(t, "PROCESSOR_PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
				}
			}
			_, err = f.api.GetProcessorScriptCircuit(ctx, &processorv1.GetProcessorScriptCircuitRequest{Name: name})
			check(err)
			_, err = f.api.OpenProcessorScriptCircuit(ctx, &processorv1.OpenProcessorScriptCircuitRequest{
				Name: name, ScriptVersion: 3, RequestId: idgen.NewString(),
			})
			check(err)
			_, err = f.api.ResetProcessorScriptCircuit(ctx, &processorv1.ResetProcessorScriptCircuitRequest{
				Name: name, ScriptVersion: 3, RequestId: idgen.NewString(),
			})
			check(err)
		})
	}
}
