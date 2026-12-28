package data

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func TestMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	_, err = NewMetrics(reg)
	require.Error(t, err, "重复注册")

	// 三个共用指标预置全部标签组合（第 15 节）
	assert.Equal(t, len(biz.Quotas), testutil.CollectAndCount(m.quotaRejections))
	assert.Equal(t, 3, testutil.CollectAndCount(m.queryTimeouts), "list / export / targets")
	assert.Equal(t, 2, testutil.CollectAndCount(m.queryRejections), "list / targets")
	for _, q := range biz.Quotas {
		assert.InDelta(t, 0, testutil.ToFloat64(m.quotaRejections.WithLabelValues(q)), 0, q)
	}

	m.InitInternalCallDenial("product", "/iot.device.v1.InternalService/CountProductDevices")
	m.InternalCall("product", "/iot.device.v1.InternalService/CountProductDevices", "allowed")
	m.QuotaRejected(biz.QuotaDevicesPerTenant)
	m.QueryTimedOut(QueryTimeoutExport)
	m.QueryRejected(biz.QueryOpTargets)
	assert.Equal(t, 2, testutil.CollectAndCount(m.securityWindows))
	m.SecurityWindow(true)
	m.SecurityWindow(false)
	assert.InDelta(t, 1, testutil.ToFloat64(m.securityWindows.WithLabelValues("complete")), 0)
	assert.Equal(t, 2, testutil.CollectAndCount(m.internalCalls), "denied 预置 + allowed")
	assert.InDelta(t, 1, testutil.ToFloat64(m.quotaRejections.WithLabelValues(biz.QuotaDevicesPerTenant)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.queryTimeouts.WithLabelValues(QueryTimeoutExport)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.queryRejections.WithLabelValues("targets")), 0)

	names := []string{
		"iot_device_quota_rejections_total", "iot_device_query_timeouts_total", "iot_device_query_rejections_total",
		"iot_device_internal_calls_total", "iot_device_security_windows_total",
	}
	mfs, err := reg.Gather()
	require.NoError(t, err)
	got := make([]string, 0, len(mfs))
	for _, mf := range mfs {
		got = append(got, mf.GetName())
	}
	assert.ElementsMatch(t, names, got, "指标名与设计第 15 节一致")

	// nil 接收者安全；不注册也可创建
	var nilM *Metrics
	nilM.InitInternalCallDenial("x", "y")
	nilM.InternalCall("x", "y", "denied")
	nilM.QuotaRejected("x")
	nilM.QueryTimedOut("x")
	nilM.QueryRejected("x")
	nilM.SecurityWindow(true)
	_, err = NewMetrics(nil)
	require.NoError(t, err)
}

// TestMetricHelpers 覆盖后续任务在 metrics_<domain>.go 中使用的注册与预置辅助。
func TestMetricHelpers(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	c := newCounterVec("example_total", "示例计数。", "result")
	h := newHistogramVec("example_seconds", "示例耗时。", metrics.DurationBuckets, "kind")
	require.NoError(t, registerCollectors(reg, c, h))
	require.Error(t, registerCollectors(reg, c), "重复注册")
	require.NoError(t, registerCollectors(nil, c), "reg 为 nil 时不注册")
	preinit(c, []string{"ok", "error"})
	h.WithLabelValues("import").Observe(0.5)
	n, err := testutil.GatherAndCount(reg, "iot_device_example_total", "iot_device_example_seconds")
	require.NoError(t, err)
	assert.Equal(t, 3, n, "两个预置的计数序列 + 一个直方图序列")

	// 双标签：预置 {kind,result} 的笛卡尔积（如 T5 的 iot_device_tasks_total）
	two := newCounterVec("example_tasks_total", "示例双标签计数。", "kind", "result")
	require.NoError(t, registerCollectors(reg, two))
	preinit(two, []string{"import", "export"}, []string{"succeeded", "failed", "canceled"})
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP iot_device_example_tasks_total 示例双标签计数。
# TYPE iot_device_example_tasks_total counter
iot_device_example_tasks_total{kind="export",result="canceled"} 0
iot_device_example_tasks_total{kind="export",result="failed"} 0
iot_device_example_tasks_total{kind="export",result="succeeded"} 0
iot_device_example_tasks_total{kind="import",result="canceled"} 0
iot_device_example_tasks_total{kind="import",result="failed"} 0
iot_device_example_tasks_total{kind="import",result="succeeded"} 0
`), "iot_device_example_tasks_total"))

	// 任一维为空时不预置
	empty := newCounterVec("example_empty_total", "示例空维度。", "kind", "result")
	require.NoError(t, registerCollectors(reg, empty))
	preinit(empty, []string{"import"}, nil)
	n, err = testutil.GatherAndCount(reg, "iot_device_example_empty_total")
	require.NoError(t, err)
	assert.Zero(t, n)
}
