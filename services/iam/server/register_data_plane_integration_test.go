//go:build integration

package server

import (
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/conf"
)

// TestDataPlaneCallers 使用不同 kid 和真实签名验证服务身份与逐方法白名单。
func TestDataPlaneCallers(t *testing.T) {
	signers := make(map[string]signer)
	e := startServerWith(t, func(cfg *conf.Config) {
		for _, name := range []string{"connector", "command", "push"} {
			s := newSigner(t, name, []string{"service"}, authn.AudienceInternalIAM)
			cfg.PrincipalToken.Keys[s.key.ID] = s.kcfg
			signers[name] = s
		}
	})
	signers["data"] = e.data
	x := newTenantITEnv(t, e)
	newUserITFixture(e, x.normal).templateRole(t, "tenant_viewer")
	role := &iamv1.ResolveRolePermissionsRequest{TenantId: x.normal.String(), Role: "tenant_viewer"}

	metrics := func() string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+e.handle.AdminAddr()+"/metrics", http.NoBody)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return string(body)
	}
	const denied = `iot_iam_internal_calls_total{caller="%s",method="/iot.iam.v1.InternalService/%s",result="denied"} %d`
	before := metrics()
	for name, s := range signers {
		t.Run(name, func(t *testing.T) {
			for _, method := range []string{"ResolveRolePermissions", "ListTenantStates", "ExpandDepartments", "ResolveAccessKey"} {
				assert.Contains(t, before, fmt.Sprintf(denied, name, method, 0))
			}
			ctx := x.service(t, s, name)
			resp, err := x.internal.ResolveRolePermissions(ctx, role)
			require.NoError(t, err)
			assert.Contains(t, resp.GetPermissions(), "connector:deviceSession:read")
			states, err := x.internal.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{})
			if name == "data" || name == "connector" {
				require.NoError(t, err)
				assert.Len(t, states.GetTenantStates(), 2)
			} else {
				assert.Equal(t, errorx.CodePermissionDenied, userITCode(err))
			}
			_, err = x.internal.ExpandDepartments(ctx, &iamv1.ExpandDepartmentsRequest{
				TenantId: x.normal.String(), DepartmentIds: []string{uuid.NewString()},
			})
			assert.Equal(t, errorx.CodePermissionDenied, userITCode(err))
			_, err = x.internal.ResolveAccessKey(ctx, &iamv1.ResolveAccessKeyRequest{AccessKeyId: "unassigned"})
			assert.Equal(t, errorx.CodePermissionDenied, userITCode(err))
		})
	}
	after := metrics()
	for name := range signers {
		for _, method := range []string{"ExpandDepartments", "ResolveAccessKey"} {
			assert.Contains(t, after, fmt.Sprintf(denied, name, method, 1))
		}
	}
	// 两者都能解析角色，只有检查 kid 与 sub 是否一致才能拒绝冒名。
	_, err := x.internal.ResolveRolePermissions(x.service(t, signers["connector"], "command"), role)
	assert.Equal(t, errorx.CodeUnauthenticated, userITCode(err))
}
