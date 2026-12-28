package data

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

// Metrics 记录受限枚举，不使用证书指纹、租户或设备标识作为标签。
type Metrics struct {
	operations, internal, samples                                    *prometheus.CounterVec
	expiring, caExpiry, rootExpiry, crlEntries, checked, signerReady prometheus.Gauge
}

// NewMetrics 注册 PKI 专属指标与告警所需的零序列。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace,
			Subsystem: biz.ServiceName, Name: name, Help: help,
		}, labels)
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace,
			Subsystem: biz.ServiceName, Name: name, Help: help,
		})
	}
	m := &Metrics{
		samples:     counter("security_samples_total", "叶证书剩余秒、终结证据及失败巡检次数。", "result"),
		operations:  counter("operations_total", "证书操作次数，按方法与结果统计，包含幂等重试。", "method", "result"),
		internal:    counter("internal_calls_total", "服务身份调用内部接口授权判定次数。", "caller", "method", "result"),
		expiring:    gauge("expiring_certificates", "未来 30 天内到期且未吊销的设备证书数。"),
		caExpiry:    gauge("issuer_expiration_timestamp_seconds", "当前中间 CA 到期时间戳。"),
		rootExpiry:  gauge("root_expiration_timestamp_seconds", "当前签发链根 CA 到期时间戳。"),
		crlEntries:  gauge("crl_max_entries", "有效签发者中最大的完整 CRL 条目数。"),
		signerReady: gauge("signer_ready", "本副本最近一次签发材料检查结果，成功为 1，失败或尚未完成为 0。"),
		checked:     gauge("expiry_check_timestamp_seconds", "上次成功完成到期巡检的时间戳。"),
	}
	for _, result := range []string{"active", "resolved", "error"} {
		m.samples.WithLabelValues(result)
	}
	for _, c := range []prometheus.Collector{
		m.operations, m.internal, m.expiring, m.samples,
		m.caExpiry, m.rootExpiry, m.crlEntries, m.checked, m.signerReady,
	} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("pki: 注册指标: %w", err)
		}
	}
	return m, nil
}

// SetSignerReady 记录本副本签发链与密钥解封的最近一次检查结果。
func (m *Metrics) SetSignerReady(ready bool) {
	if ready {
		m.signerReady.Set(1)
	} else {
		m.signerReady.Set(0)
	}
}

// InitInternalCallDenial 初始化授权拒绝计数。
func (m *Metrics) InitInternalCallDenial(caller, method string) {
	m.internal.WithLabelValues(caller, method, "denied")
}

// InternalCall 记录内部方法的授权判定。
func (m *Metrics) InternalCall(caller, method, result string) {
	m.internal.WithLabelValues(caller, method, result).Inc()
}

// Operation 记录固定 RPC 名的结果，delta 为 0 时只创建序列。
func (m *Metrics) Operation(method, result string, delta float64) {
	m.operations.WithLabelValues(method, result).Add(delta)
}

// CheckExpiry 由选主的后台组件执行。只聚合计数，不传输跨租户证书列表。审计提交成功后才更新指标。
func (s *Store) CheckExpiry(ctx context.Context) error {
	at := s.clock.Now().UTC()
	var ca caRow
	var root *x509.Certificate
	var expiring, largest int64
	err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		tx, ok := s.platform.Tx(ctx)
		if !ok {
			return db.ErrTenantRequired
		}
		if err := tx.Table("pki_ca").Select("id, expire_time, chain_pem").Where("active").Take(&ca).Error; err != nil {
			return err
		}
		// 即使根证书已过期也要上报其真实到期时间。根 CA 不进入租户安全样本。
		issuer, rest := pem.Decode([]byte(ca.ChainPEM))
		if issuer == nil || issuer.Type != "CERTIFICATE" {
			return errBundle
		}
		var err error
		root, err = x509.ParseCertificate(singlePEM(rest, "CERTIFICATE"))
		if err != nil || !root.IsCA || root.CheckSignatureFrom(root) != nil {
			return errBundle
		}
		err = tx.Table("device_certificate").Where("revoked_at IS NULL AND expire_time > ? AND expire_time <= ?",
			at, at.Add(30*24*time.Hour)).Count(&expiring).Error
		if err != nil {
			return err
		}
		err = tx.Raw(`SELECT COALESCE(MAX(revoked), 0) FROM (
   SELECT count(*) AS revoked FROM device_certificate AS c JOIN pki_ca AS ca ON c.issuer_id = ca.id
   WHERE c.revoked_at IS NOT NULL AND ca.expire_time > ? GROUP BY c.issuer_id
  ) AS counts`, at).Row().Scan(&largest)
		if err != nil {
			return err
		}
		return platformAudit(ctx, tx, s.audit, "expiry_checked", ca.ID, "pki-expiry", expiring)
	})
	if err != nil {
		return db.MapError(err)
	}
	if s.metrics == nil {
		return nil
	}
	s.metrics.expiring.Set(float64(expiring))
	s.metrics.caExpiry.Set(float64(ca.ExpireTime.Unix()))
	s.metrics.rootExpiry.Set(float64(root.NotAfter.Unix()))
	s.metrics.crlEntries.Set(float64(largest))
	s.metrics.checked.Set(float64(at.Unix()))
	return nil
}
