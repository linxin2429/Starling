package data

import (
	"fmt"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// Metrics 是 iam 的业务指标（设计文档第 15 节）：标签有界，不含租户与用户。实现各 biz 用例声明的指标接口。
// 方法对 nil 接收者安全（测试中可不注册指标）。
type Metrics struct {
	securitySamples         *prometheus.CounterVec
	loginAttempts           *prometheus.CounterVec
	loginDBLocked           prometheus.Counter
	loginDuration           *prometheus.HistogramVec
	hashDuration            *prometheus.HistogramVec
	hashInflight            prometheus.Gauge
	hashMaxConcurrency      prometheus.Gauge
	tokensIssued            *prometheus.CounterVec
	tokenRefresh            *prometheus.CounterVec
	sessionsRevoked         *prometheus.CounterVec
	versionBumps            *prometheus.CounterVec
	accessKeyResolves       *prometheus.CounterVec
	internalCalls           *prometheus.CounterVec
	grantChecks             *prometheus.CounterVec
	notificationResolutions *prometheus.CounterVec
	platformAdminLogin      prometheus.Counter
	catalogSyncs            *prometheus.CounterVec
	auditMirrors            prometheus.Counter
	orphanDEKsDeleted       prometheus.Counter
	auditRecords            *prometheus.CounterVec
	dataScopeTruncated      prometheus.Counter
}

// NewMetrics 创建并注册 iam 指标。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "iam", Name: name, Help: help,
		}, labels)
	}
	single := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "iam", Name: name, Help: help,
		})
	}
	m := &Metrics{
		securitySamples: counter("security_samples_total", "登录安全分钟样本，按汇总结果计数。", "result"),
		loginAttempts: counter("login_attempts_total",
			"登录尝试次数；result 为 succeeded / failed / locked / captcha_required / captcha_invalid / rate_limited / "+
				"password_expired / denied / unavailable，platform 表示是否平台租户。", "result", "platform"),
		loginDBLocked: single("login_db_locked_total", "库内锁定期内被拒的登录尝试（Valkey 锁标记缺失时的兜底）。"),
		loginDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: "iam", Name: "login_duration_seconds",
			Help: "登录耗时（含 argon2id）。", Buckets: metrics.DurationBuckets,
		}, []string{"result"}),
		hashDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: "iam", Name: "password_hash_duration_seconds",
			Help: "argon2id 计算耗时，op 为 hash / verify。", Buckets: metrics.DurationBuckets,
		}, []string{"op"}),
		hashInflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "iam", Name: "password_hash_inflight",
			Help: "并发中的 argon2id 计算数。",
		}),
		hashMaxConcurrency: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "iam", Name: "password_hash_max_concurrency",
			Help: "argon2id 计算的并发上限（password.max_concurrency），与 password_hash_inflight 相除得到并发占用率。",
		}),
		tokensIssued: counter("tokens_issued_total", "令牌签发次数，kind 为 access / refresh。", "kind"),
		tokenRefresh: counter("token_refresh_total",
			"刷新结果，result 为 rotated / grace_reissued / reused / invalid。", "result"),
		sessionsRevoked: counter("sessions_revoked_total", "被吊销的会话数，reason 为吊销原因。", "reason"),
		versionBumps: counter("perm_version_bumps_total",
			"版本递增次数，version 为 perm / org_tree / user。", "reason", "version"),
		accessKeyResolves: counter("access_key_resolves_total",
			"AK 解析次数，result 为 found / not_found / denied。", "result"),
		grantChecks:             counter("grant_checks_total", "授权复核批次，按调用方及结果计数。", "caller", "result"),
		notificationResolutions: counter("notification_resolutions_total", "收件人解析批次，按调用结果计数。", "result"),
		internalCalls: counter("internal_calls_total",
			"服务主体调用内部接口的次数，caller 为登记的服务名或 unknown，result 为 allowed / denied。",
			"caller", "method", "result"),
		platformAdminLogin: single("platform_admin_logins_total", "平台超级管理员登录成功次数（MFA 偏差的补偿控制）。"),
		catalogSyncs:       counter("catalog_syncs_total", "平台目录同步（逐租户），result 为 updated / skipped / error。", "result"),
		auditMirrors:       single("audit_mirrors_total", "写入平台租户的跨租户审计副本数。"),
		orphanDEKsDeleted: single("orphan_deks_deleted_total",
			"iam dek rewrap 删除的孤儿 DEK 数（只在一次性 CLI 进程内递增，serve 进程中恒为 0）。"),
		auditRecords: counter("audit_records_total",
			"审计落库结果，result 为 inserted / duplicate / duplicate_tenant_mismatch / rejected。", "result"),
		dataScopeTruncated: single("data_scope_truncated_total", "数据范围合成时因超限或无法表达而收窄的次数。"),
	}
	if reg != nil {
		for _, c := range []prometheus.Collector{
			m.loginAttempts, m.loginDBLocked, m.loginDuration, m.hashDuration, m.hashInflight, m.hashMaxConcurrency,
			m.tokensIssued,
			m.tokenRefresh, m.sessionsRevoked, m.versionBumps, m.accessKeyResolves, m.internalCalls,
			m.platformAdminLogin, m.catalogSyncs, m.auditMirrors, m.orphanDEKsDeleted, m.auditRecords,
			m.dataScopeTruncated, m.securitySamples, m.grantChecks, m.notificationResolutions,
		} {
			if err := reg.Register(c); err != nil {
				return nil, fmt.Errorf("iam: 注册指标: %w", err)
			}
		}
	}
	m.preinit()
	return m, nil
}

// preinit 把告警按「增长」判断的固定标签组合预先输出为 0。带标签的计数器在首次计数时才出现，
// 从无到 1 的变化 increase() 观察不到；预先输出后首次事件也能被 increase(...) > 0 捕获。
func (m *Metrics) preinit() {
	for _, result := range []string{biz.LoginResultFailed, biz.LoginResultLocked} {
		m.loginAttempts.WithLabelValues(result, "true")
	}
	m.accessKeyResolves.WithLabelValues("denied")
	m.auditRecords.WithLabelValues(biz.AuditIngestTenantMismatch)
	m.notificationResolutions.WithLabelValues("denied")
	m.securitySamples.WithLabelValues("error")
	for _, caller := range []string{"rule", "alarm", "notify", "data", "command", authz.UnknownCaller} {
		for _, result := range []string{"denied", "error", "allowed"} {
			m.grantChecks.WithLabelValues(caller, result)
		}
	}
}

// InitInternalCallDenial 预先输出一个「调用方 × 内部方法」组合 result="denied" 的计数（值为 0），
// 使首次越权调用也能被 increase(...) > 0 捕获（组合由 authz.CallerAuthorizer.Series 枚举）。
func (m *Metrics) InitInternalCallDenial(caller, method string) {
	if m != nil {
		m.internalCalls.WithLabelValues(caller, method, authz.CallDenied)
	}
}

// LoginAttempt 记录一次登录尝试的结果与耗时。
func (m *Metrics) LoginAttempt(result string, platform bool, d time.Duration) {
	if m == nil {
		return
	}
	m.loginAttempts.WithLabelValues(result, strconv.FormatBool(platform)).Inc()
	m.loginDuration.WithLabelValues(result).Observe(d.Seconds())
}

// LoginDBLocked 记录库内锁定期内被拒的尝试。
func (m *Metrics) LoginDBLocked() {
	if m != nil {
		m.loginDBLocked.Inc()
	}
}

// PasswordHashBegin 记录一次 argon2id 计算开始（并发数加 1）。
func (m *Metrics) PasswordHashBegin() {
	if m != nil {
		m.hashInflight.Inc()
	}
}

// PasswordHashMaxConcurrency 记录生效的 argon2id 并发上限。
func (m *Metrics) PasswordHashMaxConcurrency(n int) {
	if m != nil {
		m.hashMaxConcurrency.Set(float64(n))
	}
}

// PasswordHashEnd 记录一次 argon2id 计算结束及其耗时（耗时由调用方用注入的时钟计算，GO-80）。
func (m *Metrics) PasswordHashEnd(op string, d time.Duration) {
	if m != nil {
		m.hashInflight.Dec()
		m.hashDuration.WithLabelValues(op).Observe(d.Seconds())
	}
}

// TokenIssued 记录令牌签发。
func (m *Metrics) TokenIssued(kind string) {
	if m != nil {
		m.tokensIssued.WithLabelValues(kind).Inc()
	}
}

// TokenRefreshed 记录刷新结果。
func (m *Metrics) TokenRefreshed(result string) {
	if m != nil {
		m.tokenRefresh.WithLabelValues(result).Inc()
	}
}

// SessionsRevoked 实现 biz.VersionMetrics。
func (m *Metrics) SessionsRevoked(reason string, n int) {
	if m != nil {
		m.sessionsRevoked.WithLabelValues(reason).Add(float64(n))
	}
}

// VersionBumped 实现 biz.VersionMetrics。
func (m *Metrics) VersionBumped(version, reason string) {
	if m != nil {
		m.versionBumps.WithLabelValues(reason, version).Inc()
	}
}

// AccessKeyResolved 记录 AK 解析结果。
func (m *Metrics) AccessKeyResolved(result string) {
	if m != nil {
		m.accessKeyResolves.WithLabelValues(result).Inc()
	}
}

// InternalCall 记录服务主体调用内部接口的判定结果（authz.CallObserver）。
func (m *Metrics) InternalCall(caller, method, result string) {
	if m != nil {
		m.internalCalls.WithLabelValues(caller, method, result).Inc()
		if result == authz.CallDenied {
			switch method {
			case iamv1.InternalService_BatchCheckGrants_FullMethodName:
				m.GrantChecked(caller, "denied")
			case iamv1.InternalService_ResolveNotificationRecipients_FullMethodName:
				m.RecipientsResolved("denied")
			}
		}
	}
}

// PlatformAdminLogin 记录平台超级管理员登录。
func (m *Metrics) PlatformAdminLogin() {
	if m != nil {
		m.platformAdminLogin.Inc()
	}
}

// CatalogSynced 记录一个租户的目录同步结果。
func (m *Metrics) CatalogSynced(result string) {
	if m != nil {
		m.catalogSyncs.WithLabelValues(result).Inc()
	}
}

// AuditMirrored 记录写入的跨租户审计副本。
func (m *Metrics) AuditMirrored() {
	if m != nil {
		m.auditMirrors.Inc()
	}
}

// OrphanDEKsDeleted 记录删除的孤儿 DEK 数。
func (m *Metrics) OrphanDEKsDeleted(n int) {
	if m != nil {
		m.orphanDEKsDeleted.Add(float64(n))
	}
}

// AuditRecord 记录一条审计的落库结果。
func (m *Metrics) AuditRecord(result string) {
	if m != nil {
		m.auditRecords.WithLabelValues(result).Inc()
	}
}

// DataScopeTruncated 记录数据范围合成的收窄。
func (m *Metrics) DataScopeTruncated() {
	if m != nil {
		m.dataScopeTruncated.Inc()
	}
}

// GrantChecked 记录复核批次。未登记为复核工作进程的主体一律归入 unknown。
func (m *Metrics) GrantChecked(caller, result string) {
	if m == nil {
		return
	}
	switch caller {
	case "rule", "alarm", "notify", "data", "command":
	default:
		caller = authz.UnknownCaller
	}
	m.grantChecks.WithLabelValues(caller, result).Inc()
}

// RecipientsResolved 记录收件人解析结果。
func (m *Metrics) RecipientsResolved(result string) {
	if m != nil {
		m.notificationResolutions.WithLabelValues(result).Inc()
	}
}

// SecuritySampled 记录一次租户窗口的采样结果。
func (m *Metrics) SecuritySampled(result string) {
	if m != nil {
		m.securitySamples.WithLabelValues(result).Inc()
	}
}
