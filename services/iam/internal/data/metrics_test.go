package data

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
)

func TestMetricsPreinitAlertSeries(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	for _, caller := range []string{"apigw", "unknown"} {
		m.InitInternalCallDenial(caller, "/iot.iam.v1.InternalService/ResolveAccessKey")
	}
	var nilM *Metrics
	nilM.InitInternalCallDenial("apigw", "/m")

	want := `
# HELP iot_iam_access_key_resolves_total AK 解析次数，result 为 found / not_found / denied。
# TYPE iot_iam_access_key_resolves_total counter
iot_iam_access_key_resolves_total{result="denied"} 0
# HELP iot_iam_audit_records_total 审计落库结果，result 为 inserted / duplicate / duplicate_tenant_mismatch / rejected。
# TYPE iot_iam_audit_records_total counter
iot_iam_audit_records_total{result="duplicate_tenant_mismatch"} 0
# HELP iot_iam_internal_calls_total 服务主体调用内部接口的次数，caller 为登记的服务名或 unknown，result 为 allowed / denied。
# TYPE iot_iam_internal_calls_total counter
iot_iam_internal_calls_total{caller="apigw",method="/iot.iam.v1.InternalService/ResolveAccessKey",result="denied"} 0
iot_iam_internal_calls_total{caller="unknown",method="/iot.iam.v1.InternalService/ResolveAccessKey",result="denied"} 0
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want),
		"iot_iam_access_key_resolves_total", "iot_iam_audit_records_total", "iot_iam_internal_calls_total"))

	// 平台租户的 failed、locked 两个组合预先为 0，其他组合仍按需创建。
	require.Equal(t, 2, testutil.CollectAndCount(m.loginAttempts))
	require.InDelta(t, 0, testutil.ToFloat64(m.loginAttempts.WithLabelValues("failed", "true")), 0)
	require.InDelta(t, 0, testutil.ToFloat64(m.loginAttempts.WithLabelValues("locked", "true")), 0)
}

func TestGrantAndSampleMetrics(t *testing.T) {
	t.Parallel()
	m, err := NewMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	require.Equal(t, 18, testutil.CollectAndCount(m.grantChecks))
	require.Equal(t, 1, testutil.CollectAndCount(m.notificationResolutions))
	require.Equal(t, 1, testutil.CollectAndCount(m.securitySamples))
	m.InternalCall("device", iamv1.InternalService_BatchCheckGrants_FullMethodName, authz.CallDenied)
	m.InternalCall("rule", iamv1.InternalService_ResolveNotificationRecipients_FullMethodName, authz.CallDenied)
	m.GrantChecked("rule", "allowed")
	m.SecuritySampled("error")
	require.Equal(t, 18, testutil.CollectAndCount(m.grantChecks))
	for _, counter := range []prometheus.Counter{
		m.grantChecks.WithLabelValues(authz.UnknownCaller, "denied"),
		m.grantChecks.WithLabelValues("rule", "allowed"),
		m.notificationResolutions.WithLabelValues("denied"),
		m.securitySamples.WithLabelValues("error"),
	} {
		require.InDelta(t, 1, testutil.ToFloat64(counter), 0)
	}
	var disabled *Metrics
	disabled.GrantChecked("rule", "error")
	disabled.RecipientsResolved("error")
	disabled.SecuritySampled("error")
}
