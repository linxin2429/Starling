package data

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 需要在启动时预置 0 的标签取值（设计第 14 节：「增长」类告警用到的固定标签组合）。
const (
	// OpRead、OpWrite 为 iot_apigw_state_store_errors_total 的 op。
	OpRead  = "read"
	OpWrite = "write"
	// ReasonNoAuthResult 为 iot_apigw_outbound_token_errors_total 的 reason。
	ReasonNoAuthResult = "no_auth_result"
	// ResultError、ResultLost 为 iot_apigw_tenant_state_rebuilds_total 的失败结果。
	ResultError = "error"
	ResultLost  = "lost"
)

// 吊销表纪元写入原因（iot_apigw_revocation_epoch_resets_total 的 reason）。
var epochResetReasons = []string{"missing", "consumer_gap", "dlq", "manual"}

// 全量重建触发原因（iot_apigw_tenant_state_rebuilds_total 的 trigger）。
var rebuildTriggers = []string{"startup", "unsynced", "unknown_tenant", "version_jump", "dlq", "resync"}

// lagBuckets 是吊销与租户状态生效延迟的自定义桶（秒），说明见 lagBucketsHelp。
var lagBuckets = []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 1200}

// lagBucketsHelp 是使用 lagBuckets 的指标在帮助文本中的桶说明（OBS-14）。
const lagBucketsHelp = "自定义桶 0.1～1200 秒（OBS-14）：目标 P99 ≤ 5 秒，上端覆盖 revocation.entry_ttl（20 分钟），" +
	"晚到的事件也能落进有限的桶。"

// Metrics 是 apigw 的业务指标（设计第 14 节）：标签有界，不含租户、用户、AK、IP。各任务只调用这里的记录方法，
// 不另行注册 iot_apigw_* 指标。方法对 nil 接收者安全（测试中可不注册指标）。
type Metrics struct {
	authRequests       *prometheus.CounterVec
	authDuration       *prometheus.HistogramVec
	tokensIssued       *prometheus.CounterVec
	outboundTokenErrs  *prometheus.CounterVec
	revocationEvents   *prometheus.CounterVec
	revocationLag      prometheus.Histogram
	epochResets        *prometheus.CounterVec
	tenantStateEvents  *prometheus.CounterVec
	tenantStateLag     prometheus.Histogram
	tenantRebuilds     *prometheus.CounterVec
	tenantRebuildTime  prometheus.Histogram
	stateStoreErrors   *prometheus.CounterVec
	akCacheRequests    *prometheus.CounterVec
	akCacheEntries     prometheus.Gauge
	akCacheInvalidated *prometheus.CounterVec
	akResolves         *prometheus.CounterVec
	idempotency        *prometheus.CounterVec
	delegationAudit    *prometheus.CounterVec
	ratelimitFallbacks *prometheus.CounterVec
}

// NewMetrics 创建并注册 apigw 指标，并为增长类告警用到的标签组合预置 0。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "apigw", Name: name, Help: help,
		}, labels)
	}
	histogram := func(name, help string, buckets []float64) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: "apigw", Name: name, Help: help, Buckets: buckets,
		})
	}
	m := &Metrics{
		authRequests: counter("auth_requests_total",
			"认证结果；auth 为 jwt / aksk / anonymous（与访问日志 auth 字段同名同值），result 为 ok / missing / "+
				"token_invalid / token_expired / session_revoked / refresh_required / tenant_disabled / "+
				"tenant_mismatch / tenant_not_found / tenant_unknown / signature_invalid / signature_expired / "+
				"nonce_replayed / ip_denied / unavailable。", "auth", "result"),
		authDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: "apigw", Name: "auth_duration_seconds",
			Help: "认证中间件耗时（含 Valkey 往返），auth 同 auth_requests_total。", Buckets: metrics.DurationBuckets,
		}, []string{"auth"}),
		tokensIssued: counter("principal_tokens_issued_total",
			"内部主体令牌签发；audience 为 iam / internal，type 为 user / app / service，result 为 ok / error。",
			"audience", "type", "result"),
		outboundTokenErrs: counter("outbound_token_errors_total",
			"出站调用没有认证结果而拒绝签发令牌的次数（实现缺陷，reason 为 no_auth_result）。", "reason"),
		revocationEvents: counter("revocation_events_total",
			"吊销事件；kind 为 session / user_version，result 为 applied / expired / invalid / error。", "kind", "result"),
		revocationLag: histogram("revocation_lag_seconds",
			"会话吊销与 uv 生效延迟（应用时刻 − occur_time，秒）。"+lagBucketsHelp, lagBuckets),
		epochResets: counter("revocation_epoch_resets_total",
			"吊销表纪元写入；reason 为 missing / consumer_gap / dlq / manual。", "reason"),
		tenantStateEvents: counter("tenant_state_events_total",
			"租户状态事件合并；result 为 applied / stale / rejected_jump / invalid / error。", "result"),
		tenantStateLag: histogram("tenant_state_lag_seconds",
			"租户状态事件生效延迟（Valkey 写入成功时刻 − occur_time，秒；只观测 applied）。"+lagBucketsHelp, lagBuckets),
		tenantRebuilds: counter("tenant_state_rebuilds_total",
			"租户状态表全量重建；trigger 为 startup / unsynced / unknown_tenant / version_jump / dlq / resync，"+
				"result 为 ok / error / lost（重建中途表丢失）。", "trigger", "result"),
		tenantRebuildTime: histogram("tenant_state_rebuild_duration_seconds", "租户状态表全量重建耗时（秒）。",
			metrics.DurationBuckets),
		stateStoreErrors: counter("state_store_errors_total",
			"Valkey 状态读写失败、超时或 WAITAOF 计数不足（fail closed 的信号）；op 为 read / write。", "op"),
		akCacheRequests: counter("access_key_cache_requests_total", "AK 缓存查询；result 为 hit / miss。", "result"),
		akCacheEntries: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "apigw", Name: "access_key_cache_entries",
			Help: "AK 缓存当前条目数。",
		}),
		akCacheInvalidated: counter("access_key_cache_invalidations_total",
			"AK 缓存广播失效；scope 为 keys / tenant / all。", "scope"),
		akResolves: counter("access_key_resolves_total",
			"AK 回源 iam；result 为 found / not_found / unavailable / error / precheck_rejected（租户段预过滤拒绝）/ "+
				"throttled（超过回源全局限额）。", "result"),
		idempotency: counter("idempotency_requests_total",
			"幂等处理结果；result 为 acquired / replayed / in_progress / mismatch / not_replayable / "+
				"outcome_unknown / released / unknown / too_large / over_quota / bytes_over_quota / record_failed / "+
				"unavailable。", "result"),
		delegationAudit: counter("delegation_audit_total", "代租户审计发布；result 为 ok / error。", "result"),
		ratelimitFallbacks: counter("ratelimit_fallbacks_total",
			"限流因 Valkey 故障降级到进程内的次数；limiter 为限流层名。", "limiter"),
	}
	for _, c := range []prometheus.Collector{
		m.authRequests, m.authDuration, m.tokensIssued, m.outboundTokenErrs, m.revocationEvents, m.revocationLag,
		m.epochResets, m.tenantStateEvents, m.tenantStateLag, m.tenantRebuilds, m.tenantRebuildTime, m.stateStoreErrors,
		m.akCacheRequests, m.akCacheEntries, m.akCacheInvalidated, m.akResolves, m.idempotency, m.delegationAudit,
		m.ratelimitFallbacks,
	} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("apigw: 注册指标: %w", err)
		}
	}
	m.preset()
	return m, nil
}

// preset 为增长类告警（increase(...) > 0）用到的标签组合预置 0，使首次发生时 increase 能看到从 0 开始的增长。
func (m *Metrics) preset() {
	for _, auth := range []string{biz.AuthJWT, biz.AuthAKSK} {
		m.authRequests.WithLabelValues(auth, biz.ResultUnavailable)
		m.authRequests.WithLabelValues(auth, biz.ResultTenantUnknown)
	}
	m.outboundTokenErrs.WithLabelValues(ReasonNoAuthResult)
	m.stateStoreErrors.WithLabelValues(OpRead)
	m.stateStoreErrors.WithLabelValues(OpWrite)
	m.akResolves.WithLabelValues("unavailable")
	m.akResolves.WithLabelValues("throttled")
	for _, r := range epochResetReasons {
		m.epochResets.WithLabelValues(r)
	}
	m.tenantStateEvents.WithLabelValues("rejected_jump")
	for _, t := range rebuildTriggers {
		m.tenantRebuilds.WithLabelValues(t, ResultError)
		m.tenantRebuilds.WithLabelValues(t, ResultLost)
	}
	for _, r := range []string{"record_failed", "over_quota", "bytes_over_quota"} {
		m.idempotency.WithLabelValues(r)
	}
	m.delegationAudit.WithLabelValues(ResultError)
}

// AuthRequest 记录一次认证结果与耗时（auth 为 jwt / aksk / anonymous，result 见 biz.AuthResults）。
func (m *Metrics) AuthRequest(ctx context.Context, auth, result string, seconds float64) {
	if m == nil {
		return
	}
	m.authRequests.WithLabelValues(auth, result).Inc()
	metrics.ObserveCtx(ctx, m.authDuration.WithLabelValues(auth), seconds)
}

// PrincipalTokenIssued 记录一次内部主体令牌签发（audience 为 iam / internal，typ 为 user / app / service）。
func (m *Metrics) PrincipalTokenIssued(audience, typ string, ok bool) {
	if m == nil {
		return
	}
	result := "ok"
	if !ok {
		result = ResultError
	}
	m.tokensIssued.WithLabelValues(audience, typ, result).Inc()
}

// OutboundTokenMissing 记录一次出站调用没有认证结果（实现缺陷，D3）。
func (m *Metrics) OutboundTokenMissing() {
	if m == nil {
		return
	}
	m.outboundTokenErrs.WithLabelValues(ReasonNoAuthResult).Inc()
}

// RevocationEvent 记录一条吊销事件的处理结果（kind 为 session / user_version）。
func (m *Metrics) RevocationEvent(kind, result string) {
	if m == nil {
		return
	}
	m.revocationEvents.WithLabelValues(kind, result).Inc()
}

// RevocationLag 观测吊销生效延迟（秒）。
func (m *Metrics) RevocationLag(seconds float64) {
	if m == nil {
		return
	}
	m.revocationLag.Observe(seconds)
}

// EpochReset 记录一次吊销表纪元写入（reason 为 missing / consumer_gap / dlq / manual）。
func (m *Metrics) EpochReset(reason string) {
	if m == nil {
		return
	}
	m.epochResets.WithLabelValues(reason).Inc()
}

// TenantStateEvent 记录一条租户状态事件的合并结果。
func (m *Metrics) TenantStateEvent(result string) {
	if m == nil {
		return
	}
	m.tenantStateEvents.WithLabelValues(result).Inc()
}

// TenantStateLag 观测租户状态生效延迟（秒，只对 applied 观测）。
func (m *Metrics) TenantStateLag(seconds float64) {
	if m == nil {
		return
	}
	m.tenantStateLag.Observe(seconds)
}

// TenantStateRebuild 记录一次全量重建的结果与耗时（result 为 ok / error / lost）。
func (m *Metrics) TenantStateRebuild(trigger, result string, seconds float64) {
	if m == nil {
		return
	}
	m.tenantRebuilds.WithLabelValues(trigger, result).Inc()
	m.tenantRebuildTime.Observe(seconds)
}

// StateStoreError 记录一次 Valkey 状态读写失败（op 为 read / write）。
func (m *Metrics) StateStoreError(op string) {
	if m == nil {
		return
	}
	m.stateStoreErrors.WithLabelValues(op).Inc()
}

// AccessKeyCacheRequest 记录一次 AK 缓存查询（hit 为 true 表示命中）。
func (m *Metrics) AccessKeyCacheRequest(hit bool) {
	if m == nil {
		return
	}
	result := "miss"
	if hit {
		result = "hit"
	}
	m.akCacheRequests.WithLabelValues(result).Inc()
}

// SetAccessKeyCacheEntries 设置 AK 缓存当前条目数。
func (m *Metrics) SetAccessKeyCacheEntries(n int) {
	if m == nil {
		return
	}
	m.akCacheEntries.Set(float64(n))
}

// AccessKeyCacheInvalidation 记录一次 AK 缓存失效（scope 为 keys / tenant / all）。
func (m *Metrics) AccessKeyCacheInvalidation(scope string) {
	if m == nil {
		return
	}
	m.akCacheInvalidated.WithLabelValues(scope).Inc()
}

// AccessKeyResolve 记录一次 AK 回源结果。
func (m *Metrics) AccessKeyResolve(result string) {
	if m == nil {
		return
	}
	m.akResolves.WithLabelValues(result).Inc()
}

// IdempotencyRequest 记录一次幂等处理结果。
func (m *Metrics) IdempotencyRequest(result string) {
	if m == nil {
		return
	}
	m.idempotency.WithLabelValues(result).Inc()
}

// DelegationAudit 记录一次代租户审计发布结果。
func (m *Metrics) DelegationAudit(ok bool) {
	if m == nil {
		return
	}
	result := "ok"
	if !ok {
		result = ResultError
	}
	m.delegationAudit.WithLabelValues(result).Inc()
}

// RatelimitFallback 记录一次限流降级到进程内（limiter 为限流层名，如 apigw_ip）。
func (m *Metrics) RatelimitFallback(limiter string) {
	if m == nil {
		return
	}
	m.ratelimitFallbacks.WithLabelValues(limiter).Inc()
}
