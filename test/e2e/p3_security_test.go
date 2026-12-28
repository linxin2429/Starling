//go:build e2e

package e2e

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/test/internal/p3routes"
)

// TestP3RPCBoundaries 逐方法检查服务端鉴权顺序和网关路由。请求串行、限速，独立测试租户仅获设备读权限。
// 未登录、错误主体和缺权限应在业务请求校验之前被拒绝，不能让一个空请求的 INVALID_ARGUMENT 掩盖授权缺失。
func TestP3RPCBoundaries(t *testing.T) {
	g := newGateway(t)
	tenant, admin := g.tenantAdmin(t)
	reader := admin.tenantOperator(t, tenant, &iamv1.Role{
		Code: "p3_inventory", DisplayName: "无业务处理权限", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{"device:device:read"},
	})
	forged := map[string]string{"X-Iot-Principal": "forged", "Grpc-Metadata-X-Iot-Principal": "forged"}
	conns := map[string]*grpc.ClientConn{}
	pace := rate.NewLimiter(12, 1)
	public, internal, denied := 0, 0, 0
	for _, r := range p3routes.All() {
		require.NoError(t, pace.Wait(t.Context()))
		if conns[r.Domain] == nil {
			conns[r.Domain] = p3Unauthenticated(t, r.Domain)
		}
		input := dynamicpb.NewMessage(r.Method.Input())
		output := dynamicpb.NewMessage(r.Method.Output())
		err := conns[r.Domain].Invoke(probeCtx(t), r.RPC, input, output)
		require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), r.RPC)
		require.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err), r.RPC)
		if r.Internal {
			internal++
			res := admin.call(t, http.MethodPost, r.RPC, &emptypb.Empty{})
			require.Equal(t, http.StatusNotFound, res.status, r.RPC)
			require.Equal(t, "ROUTE_NOT_FOUND", res.body.Reason, r.RPC)
			continue
		}
		public++
		var request proto.Message
		if r.Verb != http.MethodGet && r.Verb != http.MethodDelete {
			request = &emptypb.Empty{}
		}
		res := g.call(t, r.Verb, r.Path, request, forged)
		require.Equal(t, http.StatusUnauthorized, res.status, r.RPC)
		require.Equal(t, errorx.ReasonUnauthenticated, res.body.Reason, r.RPC)
		if r.Permission == "" {
			continue
		}
		denied++
		blocked := reader.call(t, r.Verb, r.Path, request)
		require.Equal(t, http.StatusForbidden, blocked.status, "%s 需要 %s，实际 %s", r.RPC, r.Permission, blocked.body.Reason)
		require.Equal(t, errorx.ReasonPermissionDenied, blocked.body.Reason, r.RPC)
	}
	require.Positive(t, internal)
	require.Positive(t, denied)
	t.Logf("从 proto 枚举了 %d 个北向方法和 %d 个内部方法，验证了 %d 个缺权限的北向请求", public, internal, denied)
}

func p3Unauthenticated(t *testing.T, domain string) *grpc.ClientConn {
	t.Helper()
	key := strings.ToUpper(domain) + "_GRPC_ADDR"
	switch domain {
	case "data":
		key = "DATA_API_GRPC_ADDR"
	case "script":
		key = "SCRIPT_R0_GRPC_ADDR"
	}
	address := requireEnv(t, key)[key]
	cfg := grpcx.DefaultClientConfig("passthrough:///" + address)
	cfg.MaxAttempts = 1
	c, err := grpcx.Dial(cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}
