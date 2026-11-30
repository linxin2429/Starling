package server

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/iam/internal/data"
)

func TestCallerAuthorizerPreinitsDenials(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	_, err = newCallerAuthorizer(nil, map[string][]string{
		"apigw":  {"iam:accessKey:resolve"},
		"device": {"iam:rolePermission:resolve", "iam:tenantState:read"},
	}, m)
	require.NoError(t, err)

	methods := internalMethods()
	assert.Contains(t, methods, "/iot.iam.v1.InternalService/ResolveAccessKey")
	assert.Len(t, methods, 4)
	// apigw、device、unknown 三个调用方 × 4 个内部方法，均为 result="denied" 且值为 0。
	n, err := promtestutil.GatherAndCount(reg, "iot_iam_internal_calls_total")
	require.NoError(t, err)
	assert.Equal(t, 3*len(methods), n)
}
