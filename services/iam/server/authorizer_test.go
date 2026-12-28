package server

import (
	"context"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/data"
)

func TestCallerAuthorizerPreinitsDenials(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	_, err = newCallerAuthorizer(authz.New(nil), map[string][]string{
		"apigw":  {"iam:accessKey:resolve"},
		"device": {"iam:rolePermission:resolve", "iam:tenantState:read"},
	}, m)
	require.NoError(t, err)

	methods := internalMethods()
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/ResolveAccessKey")
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/BatchCheckGrants")
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/ResolveNotificationRecipients")
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/ResolveResourceGrants")
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/BatchGetTenantQuotas")
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/BatchGetTenantUsage")
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/ReportPurge")
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/ResolvePurge")
	assert.Len(t, methods, 11)
	// apigw、device、unknown 三个调用方 × 11 个内部方法，均为 result="denied" 且值为 0。
	n, err := promtestutil.GatherAndCount(reg, "iot_iam_internal_calls_total")
	require.NoError(t, err)
	assert.Equal(t, 3*len(methods), n)
}

// methodStream 让 grpc.Method(ctx) 返回指定方法名（模拟服务端调用上下文）。
type methodStream struct{ method string }

func (s methodStream) Method() string             { return s.method }
func (methodStream) SetHeader(metadata.MD) error  { return nil }
func (methodStream) SendHeader(metadata.MD) error { return nil }
func (methodStream) SetTrailer(metadata.MD) error { return nil }

// 服务主体的放行与拒绝按「调用方 × 方法」计入 iot_iam_internal_calls_total，未登记的调用方归为 unknown；
// 拒绝返回 PERMISSION_DENIED 并带 permission；调用方名不能是保留的 unknown。
func TestCallerAuthorizerCountsServiceCalls(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	az, err := newCallerAuthorizer(authz.New(nil), map[string][]string{"apigw": {"iam:accessKey:resolve"}}, m)
	require.NoError(t, err)

	const method = "/iot.iam.v1.InternalService/ResolveAccessKey"
	ctx := grpc.NewContextWithServerTransportStream(context.Background(), methodStream{method: method})
	svc := func(id string) *principal.Principal { return &principal.Principal{Type: principal.TypeService, ID: id} }
	require.NoError(t, az.Authorize(ctx, svc("apigw"), "iam:accessKey:resolve"))
	err = az.Authorize(ctx, svc("apigw"), "iam:tenantState:read")
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	assert.Equal(t, "iam:tenantState:read", errorx.From(err).Metadata()["permission"])
	err = az.Authorize(ctx, svc("rogue"), "iam:accessKey:resolve")
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))

	// 预置的拒绝序列为登记调用方（apigw）与 unknown × InternalService 全部方法，加上本次的放行 / 拒绝计数。
	want := `
# HELP iot_iam_internal_calls_total 服务主体调用内部接口的次数，caller 为登记的服务名或 unknown，result 为 allowed / denied。
# TYPE iot_iam_internal_calls_total counter
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/BatchCheckGrants",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/BatchGetTenantQuotas",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/BatchGetTenantUsage",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ExpandDepartments",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ListTenantStates",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ReportPurge",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ResolveAccessKey",result="allowed"} 1
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ResolveAccessKey",result="denied"} 1
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ResolveNotificationRecipients",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ResolvePurge",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ResolveResourceGrants",result="denied"} 0
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ResolveRolePermissions",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/BatchCheckGrants",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/BatchGetTenantQuotas",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/BatchGetTenantUsage",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ExpandDepartments",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ListTenantStates",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ReportPurge",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ResolveAccessKey",result="denied"} 1
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ResolveNotificationRecipients",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ResolvePurge",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ResolveResourceGrants",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ResolveRolePermissions",result="denied"} 0
`
	require.NoError(t, promtestutil.GatherAndCompare(reg, strings.NewReader(want), "iot_iam_internal_calls_total"))

	_, err = newCallerAuthorizer(authz.New(nil), map[string][]string{authz.UnknownCaller: {"iam:tenantState:read"}}, m)
	require.Error(t, err, "调用方名不能为 unknown")
}
