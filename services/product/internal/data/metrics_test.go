package data

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/product/internal/biz"
)

func TestMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	_, err = NewMetrics(reg)
	require.Error(t, err, "重复注册")

	// 预先输出的 0 值序列
	assert.InDelta(t, 0, testutil.ToFloat64(m.tslPublishes.WithLabelValues(PublishBudgetExceeded)), 0)
	assert.InDelta(t, 0, testutil.ToFloat64(m.quotaRejections.WithLabelValues(biz.QuotaTSLBytesPerTenant)), 0)
	assert.Equal(t, 6, testutil.CollectAndCount(m.scriptPublishes))
	assert.Equal(t, len(publishResults), testutil.CollectAndCount(m.tslPublishes))
	assert.Equal(t, len(quotaNames), testutil.CollectAndCount(m.quotaRejections))
	assert.Equal(t, len(signatureResults), testutil.CollectAndCount(m.signatureVerification))
	assert.Equal(t, len(secretOperations), testutil.CollectAndCount(m.secretOperations))

	m.InitInternalCallDenial("device", "/iot.product.v1.InternalService/ResolveProductConfig")
	m.InternalCall("device", "/iot.product.v1.InternalService/ResolveProductConfig", "allowed")
	m.TSLPublished(PublishPublished)
	m.ScriptPublished(biz.PublishResultUnavailable)
	assert.InDelta(t, 1, testutil.ToFloat64(m.scriptPublishes.WithLabelValues(biz.PublishResultUnavailable)), 0)
	m.TSLPublishDuration(context.Background(), 30*time.Millisecond)
	m.TSLRowBudget(0.5)
	m.TenantTSLUsage(0.25)
	m.QuotaRejected(biz.QuotaProductsPerTenant)
	m.SignatureVerified(SignatureInvalid)
	m.SecretOperation(SecretOperationReveal)
	m.KeyCollision()

	assert.Equal(t, 2, testutil.CollectAndCount(m.internalCalls), "denied 预置 + allowed")
	assert.InDelta(t, 1, testutil.ToFloat64(m.tslPublishes.WithLabelValues(PublishPublished)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.quotaRejections.WithLabelValues(biz.QuotaProductsPerTenant)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.signatureVerification.WithLabelValues(SignatureInvalid)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.secretOperations.WithLabelValues(SecretOperationReveal)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.keyCollisions), 0)
	assert.Equal(t, 1, testutil.CollectAndCount(m.tslPublishDuration))
	names := []string{
		"iot_product_script_publishes_total",
		"iot_product_tsl_publishes_total", "iot_product_quota_rejections_total", "iot_product_tenant_tsl_usage_ratio",
		"iot_product_tsl_publish_duration_seconds", "iot_product_tsl_row_budget_ratio",
		"iot_product_internal_calls_total", "iot_product_signature_verifications_total",
		"iot_product_secret_operations_total", "iot_product_key_collisions_total",
	}
	n, err := testutil.GatherAndCount(reg, names...)
	require.NoError(t, err)
	assert.Positive(t, n)
	mfs, err := reg.Gather()
	require.NoError(t, err)
	assert.Len(t, mfs, len(names), "指标名与设计第 15 节一致")
	for _, mf := range mfs {
		assert.Contains(t, names, mf.GetName())
	}

	// nil 接收者安全；不注册也可创建
	var nilM *Metrics
	nilM.InitInternalCallDenial("x", "y")
	nilM.InternalCall("x", "y", "denied")
	nilM.TSLPublished(PublishPublished)
	nilM.ScriptPublished(PublishPublished)
	nilM.TSLPublishDuration(context.Background(), time.Second)
	nilM.TSLRowBudget(1)
	nilM.TenantTSLUsage(1)
	nilM.QuotaRejected("x")
	nilM.SignatureVerified("x")
	nilM.SecretOperation("x")
	nilM.KeyCollision()
	_, err = NewMetrics(nil)
	require.NoError(t, err)
}
