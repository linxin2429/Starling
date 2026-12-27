package data

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// 指标标签取值（设计第 15 节）。
const (
	// PublishPublished 等为 iot_product_tsl_publishes_total 的 result。
	PublishPublished       = "published"
	PublishInvalid         = "invalid"
	PublishIncompatible    = "incompatible"
	PublishBudgetExceeded  = "budget_exceeded"
	PublishWarningsNotAck  = "warnings_not_acknowledged"
	PublishUnchanged       = "unchanged"
	PublishConflict        = "conflict"
	PublishQuotaExceeded   = "quota_exceeded"
	SignatureValid         = "valid"
	SignatureInvalid       = "invalid"
	SignatureDisabled      = "disabled"
	SecretOperationReveal  = "reveal"
	SecretOperationReset   = "reset"
	internalCallDenied     = "denied"
	productMetricSubsystem = "product"
)

// publishResults、quotaNames、signatureResults、secretOperations 是告警或看板按「增长」判断的固定标签组合，预先输出为 0。
var (
	publishResults = []string{
		PublishPublished, PublishInvalid, PublishIncompatible, PublishBudgetExceeded, PublishWarningsNotAck,
		PublishUnchanged, PublishConflict, PublishQuotaExceeded,
	}
	quotaNames = []string{
		biz.QuotaProductsPerTenant, biz.QuotaTSLBytesPerTenant, biz.QuotaTopicClassesPerProduct,
		biz.QuotaThingModelVersionsPerProduct, biz.QuotaScriptVersionsPerProduct,
	}
	signatureResults = []string{SignatureValid, SignatureInvalid, SignatureDisabled}
	secretOperations = []string{SecretOperationReveal, SecretOperationReset}
)

// ratioBuckets 是比例类直方图的桶（0.1～1.0）。
var ratioBuckets = []float64{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1}

// Metrics 是 product 的业务指标（设计文档第 15 节）：标签有界，不含租户与产品。方法对 nil 接收者安全（测试中可不注册指标）。
type Metrics struct {
	scriptPublishes       *prometheus.CounterVec
	tslPublishes          *prometheus.CounterVec
	quotaRejections       *prometheus.CounterVec
	tenantTSLUsage        prometheus.Histogram
	tslPublishDuration    prometheus.Histogram
	tslRowBudget          prometheus.Histogram
	internalCalls         *prometheus.CounterVec
	signatureVerification *prometheus.CounterVec
	secretOperations      *prometheus.CounterVec
	keyCollisions         prometheus.Counter
}

// NewMetrics 创建并注册 product 指标（reg 为 nil 时只创建不注册）。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: productMetricSubsystem, Name: name, Help: help,
		}, labels)
	}
	histogram := func(name, help string, buckets []float64) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: productMetricSubsystem, Name: name, Help: help, Buckets: buckets,
		})
	}
	m := &Metrics{
		scriptPublishes: counter("script_publishes_total",
			"脚本发布结果，result 为 published / invalid / unchanged / conflict / quota_exceeded / unavailable。", "result"),
		tslPublishes: counter("tsl_publishes_total",
			"物模型发布结果，result 为 published / invalid / incompatible / budget_exceeded / "+
				"warnings_not_acknowledged / unchanged / conflict / quota_exceeded。", "result"),
		quotaRejections: counter("quota_rejections_total",
			"配额拒绝次数，quota 为 products_per_tenant / tsl_bytes_per_tenant / topic_classes_per_product / "+
				"thing_model_versions_per_product / script_versions_per_product。", "quota"),
		tenantTSLUsage: histogram("tenant_tsl_usage_ratio",
			"每次写入草稿或版本后，该租户物模型和脚本存储计费字节 ÷ 配额。", ratioBuckets),
		tslPublishDuration: histogram("tsl_publish_duration_seconds",
			"物模型发布事务耗时（含规划）。", metrics.DurationBuckets),
		tslRowBudget: histogram("tsl_row_budget_ratio",
			"发布后累积行长 ÷ 40960（预算余量）。", ratioBuckets),
		internalCalls: counter("internal_calls_total",
			"服务主体调用内部接口的次数，caller 为登记的服务名或 unknown，result 为 allowed / denied。",
			"caller", "method", "result"),
		signatureVerification: counter("signature_verifications_total",
			"动态注册签名校验结果，result 为 valid / invalid / disabled。", "result"),
		secretOperations: counter("secret_operations_total", "productSecret 的查看与重置次数，op 为 reveal / reset。", "op"),
		keyCollisions: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: productMetricSubsystem, Name: "key_collisions_total",
			Help: "productKey 生成冲突次数（正常恒为 0）。",
		}),
	}
	if reg != nil {
		for _, c := range []prometheus.Collector{
			m.tslPublishes, m.quotaRejections, m.tenantTSLUsage, m.tslPublishDuration, m.tslRowBudget, m.internalCalls,
			m.signatureVerification, m.secretOperations, m.keyCollisions, m.scriptPublishes,
		} {
			if err := reg.Register(c); err != nil {
				return nil, fmt.Errorf("product: 注册指标: %w", err)
			}
		}
	}
	m.preinit()
	return m, nil
}

// preinit 把告警与看板按「增长」判断的固定标签组合预先输出为 0：带标签的计数器在首次计数时才出现，
// 从无到 1 的变化 increase() 观察不到。
func (m *Metrics) preinit() {
	for _, r := range []string{
		biz.PublishResultPublished, biz.PublishResultInvalid, biz.PublishResultUnchanged,
		biz.PublishResultConflict, biz.PublishResultQuotaExceeded, biz.PublishResultUnavailable,
	} {
		m.scriptPublishes.WithLabelValues(r)
	}
	for _, r := range publishResults {
		m.tslPublishes.WithLabelValues(r)
	}
	for _, q := range quotaNames {
		m.quotaRejections.WithLabelValues(q)
	}
	for _, r := range signatureResults {
		m.signatureVerification.WithLabelValues(r)
	}
	for _, op := range secretOperations {
		m.secretOperations.WithLabelValues(op)
	}
}

// InitInternalCallDenial 预先输出一个「调用方 × 内部方法」组合 result="denied" 的计数（值为 0），
// 使首次越权调用也能被 increase(...) > 0 捕获（组合由 authz.CallerAuthorizer.Series 枚举）。
func (m *Metrics) InitInternalCallDenial(caller, method string) {
	if m != nil {
		m.internalCalls.WithLabelValues(caller, method, internalCallDenied)
	}
}

// InternalCall 记录服务主体调用内部接口的判定结果（authz.CallObserver）。
func (m *Metrics) InternalCall(caller, method, result string) {
	if m != nil {
		m.internalCalls.WithLabelValues(caller, method, result).Inc()
	}
}

// ScriptPublished 记录一次脚本发布结果。
func (m *Metrics) ScriptPublished(result string) {
	if m != nil {
		m.scriptPublishes.WithLabelValues(result).Inc()
	}
}

// TSLPublished 记录一次物模型发布的结果。
func (m *Metrics) TSLPublished(result string) {
	if m != nil {
		m.tslPublishes.WithLabelValues(result).Inc()
	}
}

// TSLPublishDuration 记录发布事务耗时（耗时由调用方用注入的时钟计算，GO-80），带 trace exemplar。
func (m *Metrics) TSLPublishDuration(ctx context.Context, d time.Duration) {
	if m != nil {
		metrics.ObserveCtx(ctx, m.tslPublishDuration, d.Seconds())
	}
}

// TSLRowBudget 记录发布后的累积行长占预算的比例。
func (m *Metrics) TSLRowBudget(ratio float64) {
	if m != nil {
		m.tslRowBudget.Observe(ratio)
	}
}

// TenantTSLUsage 记录写入草稿或版本后租户物模型存储的占用比例。
func (m *Metrics) TenantTSLUsage(ratio float64) {
	if m != nil {
		m.tenantTSLUsage.Observe(ratio)
	}
}

// QuotaRejected 记录一次配额拒绝。
func (m *Metrics) QuotaRejected(quota string) {
	if m != nil {
		m.quotaRejections.WithLabelValues(quota).Inc()
	}
}

// SignatureVerified 记录一次动态注册签名校验的结果。
func (m *Metrics) SignatureVerified(result string) {
	if m != nil {
		m.signatureVerification.WithLabelValues(result).Inc()
	}
}

// SecretOperation 记录一次 productSecret 的查看或重置。
func (m *Metrics) SecretOperation(op string) {
	if m != nil {
		m.secretOperations.WithLabelValues(op).Inc()
	}
}

// KeyCollision 记录一次 productKey 生成冲突。
func (m *Metrics) KeyCollision() {
	if m != nil {
		m.keyCollisions.Inc()
	}
}
