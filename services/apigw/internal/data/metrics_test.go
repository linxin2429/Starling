package data_test

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// designMetrics 是设计第 14 节列出的全部 apigw 指标及类型。
var designMetrics = map[string]dto.MetricType{
	"iot_apigw_auth_requests_total":                   dto.MetricType_COUNTER,
	"iot_apigw_auth_duration_seconds":                 dto.MetricType_HISTOGRAM,
	"iot_apigw_principal_tokens_issued_total":         dto.MetricType_COUNTER,
	"iot_apigw_outbound_token_errors_total":           dto.MetricType_COUNTER,
	"iot_apigw_revocation_events_total":               dto.MetricType_COUNTER,
	"iot_apigw_revocation_lag_seconds":                dto.MetricType_HISTOGRAM,
	"iot_apigw_revocation_epoch_resets_total":         dto.MetricType_COUNTER,
	"iot_apigw_tenant_state_events_total":             dto.MetricType_COUNTER,
	"iot_apigw_tenant_state_lag_seconds":              dto.MetricType_HISTOGRAM,
	"iot_apigw_tenant_state_rebuilds_total":           dto.MetricType_COUNTER,
	"iot_apigw_tenant_state_rebuild_duration_seconds": dto.MetricType_HISTOGRAM,
	"iot_apigw_state_store_errors_total":              dto.MetricType_COUNTER,
	"iot_apigw_access_key_cache_requests_total":       dto.MetricType_COUNTER,
	"iot_apigw_access_key_cache_entries":              dto.MetricType_GAUGE,
	"iot_apigw_access_key_cache_invalidations_total":  dto.MetricType_COUNTER,
	"iot_apigw_access_key_resolves_total":             dto.MetricType_COUNTER,
	"iot_apigw_idempotency_requests_total":            dto.MetricType_COUNTER,
	"iot_apigw_delegation_audit_total":                dto.MetricType_COUNTER,
	"iot_apigw_ratelimit_fallbacks_total":             dto.MetricType_COUNTER,
}

// presets 是设计第 14 节要求在启动时预置 0 的标签组合（每项为 指标名 → 标签）。
var presets = []struct {
	name   string
	labels map[string]string
}{
	{"iot_apigw_auth_requests_total", map[string]string{"auth": "jwt", "result": "unavailable"}},
	{"iot_apigw_auth_requests_total", map[string]string{"auth": "aksk", "result": "unavailable"}},
	{"iot_apigw_auth_requests_total", map[string]string{"auth": "jwt", "result": "tenant_unknown"}},
	{"iot_apigw_auth_requests_total", map[string]string{"auth": "aksk", "result": "tenant_unknown"}},
	{"iot_apigw_outbound_token_errors_total", map[string]string{"reason": "no_auth_result"}},
	{"iot_apigw_state_store_errors_total", map[string]string{"op": "read"}},
	{"iot_apigw_state_store_errors_total", map[string]string{"op": "write"}},
	{"iot_apigw_access_key_resolves_total", map[string]string{"result": "unavailable"}},
	{"iot_apigw_access_key_resolves_total", map[string]string{"result": "throttled"}},
	{"iot_apigw_revocation_epoch_resets_total", map[string]string{"reason": "missing"}},
	{"iot_apigw_revocation_epoch_resets_total", map[string]string{"reason": "consumer_gap"}},
	{"iot_apigw_revocation_epoch_resets_total", map[string]string{"reason": "dlq"}},
	{"iot_apigw_revocation_epoch_resets_total", map[string]string{"reason": "manual"}},
	{"iot_apigw_tenant_state_events_total", map[string]string{"result": "rejected_jump"}},
	{"iot_apigw_tenant_state_rebuilds_total", map[string]string{"trigger": "startup", "result": "error"}},
	{"iot_apigw_tenant_state_rebuilds_total", map[string]string{"trigger": "resync", "result": "lost"}},
	{"iot_apigw_idempotency_requests_total", map[string]string{"result": "record_failed"}},
	{"iot_apigw_idempotency_requests_total", map[string]string{"result": "over_quota"}},
	{"iot_apigw_idempotency_requests_total", map[string]string{"result": "bytes_over_quota"}},
	{"iot_apigw_delegation_audit_total", map[string]string{"result": "error"}},
}

func gather(t *testing.T, reg *prometheus.Registry) map[string]*dto.MetricFamily {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	out := map[string]*dto.MetricFamily{}
	for _, mf := range mfs {
		out[mf.GetName()] = mf
	}
	return out
}

func find(mf *dto.MetricFamily, labels map[string]string) *dto.Metric {
	if mf == nil {
		return nil
	}
	for _, m := range mf.GetMetric() {
		got := map[string]string{}
		for _, lp := range m.GetLabel() {
			got[lp.GetName()] = lp.GetValue()
		}
		match := len(got) == len(labels)
		for k, v := range labels {
			match = match && got[k] == v
		}
		if match {
			return m
		}
	}
	return nil
}

func TestMetricsRegisteredAndPreset(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	fams := gather(t, reg)
	for _, p := range presets {
		metric := find(fams[p.name], p.labels)
		if assert.NotNil(t, metric, "%s%v 未预置", p.name, p.labels) {
			assert.Zero(t, metric.GetCounter().GetValue(), "%s%v", p.name, p.labels)
		}
	}

	// 没有子序列的向量与没有观测的直方图不出现在 Gather 结果中：各记录一次后检查全部指标都已注册且类型一致
	ctx := context.Background()
	m.AuthRequest(ctx, "jwt", "ok", 0.01)
	m.PrincipalTokenIssued("iam", "user", true)
	m.RevocationEvent("session", "applied")
	m.RevocationLag(1)
	m.TenantStateLag(1)
	m.TenantStateRebuild("startup", "ok", 2)
	m.AccessKeyCacheRequest(true)
	m.SetAccessKeyCacheEntries(3)
	m.AccessKeyCacheInvalidation("all")
	m.RatelimitFallback("apigw_ip")
	fams = gather(t, reg)
	for name, typ := range designMetrics {
		mf, ok := fams[name]
		if assert.True(t, ok, "未注册 %s", name) {
			assert.Equal(t, typ, mf.GetType(), name)
		}
	}
	for _, name := range []string{"iot_apigw_revocation_lag_seconds", "iot_apigw_tenant_state_lag_seconds"} {
		assert.Contains(t, fams[name].GetHelp(), "自定义桶", "%s 的帮助文本须说明自定义桶（OBS-14）", name)
	}
	_, err = data.NewMetrics(reg)
	assert.Error(t, err, "重复注册")
}

func TestMetricsRecord(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	m.PrincipalTokenIssued("iam", "user", true)
	m.PrincipalTokenIssued("iam", "user", false)
	m.OutboundTokenMissing()
	m.RevocationEvent("session", "applied")
	m.EpochReset("manual")
	m.TenantStateEvent("applied")
	m.StateStoreError("read")
	m.AccessKeyCacheRequest(true)
	m.AccessKeyCacheRequest(false)
	m.AccessKeyCacheInvalidation("tenant")
	m.AccessKeyResolve("found")
	m.IdempotencyRequest("replayed")
	m.DelegationAudit(true)
	m.DelegationAudit(false)
	m.RatelimitFallback("apigw_ip")
	fams := gather(t, reg)
	cases := []struct {
		name   string
		labels map[string]string
	}{
		{"iot_apigw_principal_tokens_issued_total", map[string]string{"audience": "iam", "type": "user", "result": "ok"}},
		{"iot_apigw_principal_tokens_issued_total", map[string]string{"audience": "iam", "type": "user", "result": "error"}},
		{"iot_apigw_outbound_token_errors_total", map[string]string{"reason": "no_auth_result"}},
		{"iot_apigw_revocation_events_total", map[string]string{"kind": "session", "result": "applied"}},
		{"iot_apigw_revocation_epoch_resets_total", map[string]string{"reason": "manual"}},
		{"iot_apigw_tenant_state_events_total", map[string]string{"result": "applied"}},
		{"iot_apigw_state_store_errors_total", map[string]string{"op": "read"}},
		{"iot_apigw_access_key_cache_requests_total", map[string]string{"result": "hit"}},
		{"iot_apigw_access_key_cache_requests_total", map[string]string{"result": "miss"}},
		{"iot_apigw_access_key_cache_invalidations_total", map[string]string{"scope": "tenant"}},
		{"iot_apigw_access_key_resolves_total", map[string]string{"result": "found"}},
		{"iot_apigw_idempotency_requests_total", map[string]string{"result": "replayed"}},
		{"iot_apigw_delegation_audit_total", map[string]string{"result": "ok"}},
		{"iot_apigw_delegation_audit_total", map[string]string{"result": "error"}},
		{"iot_apigw_ratelimit_fallbacks_total", map[string]string{"limiter": "apigw_ip"}},
	}
	for _, c := range cases {
		metric := find(fams[c.name], c.labels)
		if assert.NotNil(t, metric, "%s%v", c.name, c.labels) {
			assert.InDelta(t, 1, metric.GetCounter().GetValue(), 0, "%s%v", c.name, c.labels)
		}
	}

	var nilMetrics *data.Metrics // 测试中可不注册指标：全部记录方法对 nil 接收者安全
	assert.NotPanics(t, func() {
		nilMetrics.AuthRequest(context.Background(), "jwt", "ok", 1)
		nilMetrics.PrincipalTokenIssued("iam", "user", true)
		nilMetrics.OutboundTokenMissing()
		nilMetrics.RevocationEvent("session", "applied")
		nilMetrics.RevocationLag(1)
		nilMetrics.EpochReset("missing")
		nilMetrics.TenantStateEvent("applied")
		nilMetrics.TenantStateLag(1)
		nilMetrics.TenantStateRebuild("startup", "ok", 1)
		nilMetrics.StateStoreError("read")
		nilMetrics.AccessKeyCacheRequest(true)
		nilMetrics.SetAccessKeyCacheEntries(1)
		nilMetrics.AccessKeyCacheInvalidation("all")
		nilMetrics.AccessKeyResolve("found")
		nilMetrics.IdempotencyRequest("acquired")
		nilMetrics.DelegationAudit(true)
		nilMetrics.RatelimitFallback("apigw_ip")
	})
}
