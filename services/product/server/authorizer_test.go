package server

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/services/product/internal/data"
)

func TestCallerAuthorizerPreinitsDenials(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	users := authz.New(authz.RoleProviderFunc(func(context.Context, string, string) (authz.Grant, error) {
		return authz.Grant{}, nil
	}))
	_, err = newCallerAuthorizer(users, conf.DefaultConfig().Internal.Callers, m)
	require.NoError(t, err)

	methods := internalMethods()
	assert.ElementsMatch(t, []string{
		"/iot.product.v1.InternalService/BatchGetTenantUsage",
		"/iot.product.v1.InternalService/ResolveProductConfig", "/iot.product.v1.InternalService/ResolveThingModel",
		"/iot.product.v1.InternalService/ResolveStorageSchema", "/iot.product.v1.InternalService/VerifyProductSignature",
		"/iot.product.v1.InternalService/ResolveProductScript",
		"/iot.product.v1.InternalService/ResolvePurge", "/iot.product.v1.InternalService/ReportPurge",
	}, methods)
	// 白名单与 unknown 对应全部内部方法，均为 result="denied" 且值为 0
	n, err := promtestutil.GatherAndCount(reg, "iot_product_internal_calls_total")
	require.NoError(t, err)
	assert.Equal(t, (len(conf.DefaultConfig().Internal.Callers)+1)*len(methods), n)

	_, err = newCallerAuthorizer(users, map[string][]string{"unknown": {conf.PermResolveThingModel}}, m)
	require.Error(t, err, "调用方名不能为 unknown")
}
