// Package conf 定义通知服务各独立运行单元的配置。
package conf

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// EgressConfig 限定独立出站进程的协议清单、真实目的、并发和网络预算。零渠道表示禁止外发。
type EgressConfig struct {
	PolicyRevision        int64           `koanf:"policy_revision"`
	EnabledChannels       []string        `koanf:"enabled_channels"`
	Targets               []egress.Target `koanf:"targets"`
	DenyCIDRs             []string        `koanf:"deny_cidrs"`
	Timeout               time.Duration   `koanf:"timeout"`
	DialTimeout           time.Duration   `koanf:"dial_timeout"`
	TLSHandshakeTimeout   time.Duration   `koanf:"tls_handshake_timeout"`
	ResponseHeaderTimeout time.Duration   `koanf:"response_header_timeout"`
	MaxResponseBytes      int64           `koanf:"max_response_bytes"`
	MaxRedirects          int             `koanf:"max_redirects"`
	ProxyURL              string          `koanf:"proxy_url" secret:"dsn"`
	SendSlots             int             `koanf:"send_slots"`
	QuerySlots            int             `koanf:"query_slots"`
	ProbeSlots            int             `koanf:"probe_slots"`
}

// DefaultEgressConfig 默认不批准任何协议和网络目的。
func DefaultEgressConfig() EgressConfig {
	return EgressConfig{
		PolicyRevision: 1, Timeout: 8 * time.Second, DialTimeout: 2 * time.Second,
		TLSHandshakeTimeout: 2 * time.Second, ResponseHeaderTimeout: 3 * time.Second,
		MaxResponseBytes: 64 << 10, SendSlots: 32, QuerySlots: 8, ProbeSlots: 2,
	}
}

// ClientConfig 从已校验配置构建专用 HTTP/TCP 策略，不读取环境代理。
func (c EgressConfig) ClientConfig() egress.Config {
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Timeout = c.Timeout
	cfg.DialTimeout = c.DialTimeout
	cfg.TLSHandshakeTimeout = c.TLSHandshakeTimeout
	cfg.ResponseHeaderTimeout = c.ResponseHeaderTimeout
	cfg.MaxResponseBytes = c.MaxResponseBytes
	cfg.MaxResponseHeaderBytes = 16 << 10
	cfg.MaxIdleConnsPerHost = 2
	cfg.IdleConnTimeout = 30 * time.Second
	cfg.Policy = egress.PolicyConfig{
		Targets: c.Targets, DenyCIDRs: c.DenyCIDRs, AllowedPorts: []int{443, 465},
	}
	return cfg
}

// Validate 拒绝放宽网络约束、跨类借槽、空出口清单下启用渠道及假冒协议。
func (c EgressConfig) Validate() error {
	maxCfg := DefaultEgressConfig()
	switch {
	case c.PolicyRevision < 1 || c.ProxyURL != "" || c.MaxRedirects != 0:
		return errors.New("notify: 出口策略缺失或配置了代理、重定向")
	case c.Timeout > maxCfg.Timeout || c.DialTimeout > maxCfg.DialTimeout ||
		c.TLSHandshakeTimeout > maxCfg.TLSHandshakeTimeout || c.ResponseHeaderTimeout > maxCfg.ResponseHeaderTimeout ||
		c.MaxResponseBytes > maxCfg.MaxResponseBytes:
		return errors.New("notify: 出口时限或响应体上限超过平台预算")
	case !c.validSlots():
		return errors.New("notify: 发送槽应按八种渠道均分，查询和连接测试单独限制")
	case len(c.EnabledChannels) > 0 && len(c.Targets) == 0:
		return errors.New("notify: 启用外发前必须配置域名、端口和允许的公网网段")
	}
	cfg := c.ClientConfig()
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("notify: 出口协议配置: %w", err)
	}
	p, err := egress.NewPolicy(cfg.Policy)
	if err != nil {
		return fmt.Errorf("notify: 出口网络策略: %w", err)
	}
	return c.checkChannels(p)
}

func (c EgressConfig) checkChannels(p *egress.Policy) error {
	kinds := dispatch.Channels()
	for i, name := range c.EnabledChannels {
		kind := dispatch.Channel(name)
		if !slices.Contains(kinds, kind) || slices.Contains(c.EnabledChannels[:i], name) {
			return errors.New("notify: 重复或未知的出口协议")
		}
		host, port := kind.Address(dispatch.Endpoint{})
		if host == "" {
			if !slices.ContainsFunc(c.Targets, func(t egress.Target) bool { return t.Port == port }) {
				return errors.New("notify: SMTP 或 Webhook 未登记受控目标")
			}
			continue
		}
		if err := p.CheckTarget(host, port); err != nil {
			return fmt.Errorf("notify: 渠道固定地址未批准: %w", err)
		}
	}
	return nil
}

func (c EgressConfig) validSlots() bool {
	return c.SendSlots >= 8 && c.SendSlots <= 32 && c.SendSlots%8 == 0 &&
		c.QuerySlots >= 1 && c.QuerySlots <= 8 && c.ProbeSlots >= 1 && c.ProbeSlots <= 2
}

// DeliveryConfig 限定业务自动发送总次数（含首次）和显式补偿总次数。专用实发验收分别为 1 和 0。
type DeliveryConfig struct {
	AutoAttempts   int `koanf:"auto_attempts"`
	ManualAttempts int `koanf:"manual_attempts"`
}

// DefaultDeliveryConfig 生产默认包含最多四次明确可重试的发送和两次受控补偿。
func DefaultDeliveryConfig() DeliveryConfig {
	return DeliveryConfig{AutoAttempts: 4, ManualAttempts: 2}
}

// Validate 阻止提高平台重试上界。
func (d DeliveryConfig) Validate() error {
	if !d.Limits().Valid() {
		return errors.New("notify: 自动发送必须为 1 到 4 次，补偿必须为 0 到 2 次")
	}
	return nil
}

// Limits 按调度规则快照化，已有工作重启后不能放宽原先更小的上限。
func (d DeliveryConfig) Limits() dispatch.RetryLimits {
	return dispatch.RetryLimits{AutoLimit: d.AutoAttempts, ManualLimit: d.ManualAttempts}
}
