package server

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/data"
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
		"/iot.device.v1.InternalService/BatchGetTenantUsage", "/iot.device.v1.InternalService/SummarizeDevices",
		"/iot.device.v1.InternalService/CountProductDevices", "/iot.device.v1.InternalService/ResolveDeviceAuthContext",
		"/iot.device.v1.InternalService/BatchResolveSubDevices", "/iot.device.v1.InternalService/CheckAttachedProducts",
		"/iot.device.v1.InternalService/BatchGetDeviceGateways",
		"/iot.device.v1.InternalService/ResolveDeviceTargets", "/iot.device.v1.InternalService/ResolveDeviceIdentity",
		"/iot.device.v1.InternalService/AuthorizeDeviceRegistration", "/iot.device.v1.InternalService/RegisterDevice",
		"/iot.device.v1.InternalService/ProvisionDevice", "/iot.device.v1.InternalService/BatchGetDeviceStatus",
		"/iot.device.v1.InternalService/ListRuleScope", "/iot.device.v1.InternalService/ListRuleScopeChanges",
		"/iot.device.v1.InternalService/BatchGetRuleScope", "/iot.device.v1.InternalService/ReportSecurityWindow",
		"/iot.device.v1.InternalService/WriteRuleShadow", "/iot.device.v1.InternalService/GetRuleShadowWrite",
		"/iot.device.v1.InternalService/WriteJobShadow", "/iot.device.v1.InternalService/BuildConfigPush",
		"/iot.device.v1.InternalService/ResolvePurge", "/iot.device.v1.InternalService/ReportPurge",
		"/iot.device.v1.InternalService/ListTenantDeviceIds",
	}, methods)
	// 白名单与 unknown 对应全部内部方法，均为 result="denied" 且值为 0
	n, err := promtestutil.GatherAndCount(reg, "iot_device_internal_calls_total")
	require.NoError(t, err)
	assert.Equal(t, (len(conf.DefaultConfig().Internal.Callers)+1)*len(methods), n)

	_, err = newCallerAuthorizer(users, map[string][]string{"unknown": {conf.PermResolveDeviceTargets}}, m)
	require.Error(t, err, "调用方名不能为 unknown")
}
