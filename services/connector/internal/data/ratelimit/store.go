// Package ratelimit 实现 connector 的 Valkey GCRA、短期封禁及部署黑名单。
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	limit "github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const prefix = "iot:rl:connector:"

// Store 共用会话客户端。调用方应禁用自动重试并让客户端遵守每条命令的 context 时限。
type Store struct {
	client    redis.UniversalClient
	limiter   limit.Limiter
	settings  conf.Admission
	limits    admission.Limits
	timeout   time.Duration
	clk       clock.Clock
	log       *telemetry.Logger
	metrics   *telemetry.Metrics
	blocklist atomic.Pointer[blocklist]
}

// New 在监听前加载首版黑名单。Valkey 不可用时保留进程内令牌桶，登记会话仍须通过注册表。
func New(cfg *conf.Config, client redis.UniversalClient, clk clock.Clock, log *telemetry.Logger,
	metrics *telemetry.Metrics, limiterMetrics *limit.Metrics,
) (*Store, error) {
	if cfg == nil || client == nil || clk == nil || log == nil || metrics == nil {
		return nil, errors.New("准入控制缺少必要依赖")
	}
	if cfg.Registry.OpTimeout <= 0 || cfg.Admission.BlocklistInterval <= 0 {
		return nil, errors.New("准入控制的操作时限与黑名单轮询周期必须为正")
	}
	limits, err := configuredLimits(cfg.Admission, cfg.Downlink.Rate)
	if err != nil {
		return nil, err
	}
	var remote limit.Limiter = limit.NewValkey(client, limit.WithKeyPrefix(prefix))
	if limiterMetrics != nil {
		remote = limit.Instrument(remote, limiterMetrics, "connector")
	}
	local := limit.NewLocal(100000, limit.WithClock(clk))
	fallback := limit.Fallback(remote, local, func(ctx context.Context, err error) {
		log.Failure(ctx, "admission_fallback", err)
	})
	s := &Store{
		client: client, limiter: fallback, settings: cfg.Admission, limits: limits, timeout: cfg.Registry.OpTimeout,
		clk: clk, log: log, metrics: metrics,
	}
	if cfg.Admission.BlocklistPath != "" {
		if _, err = s.reload(); err != nil {
			return nil, fmt.Errorf("加载准入黑名单: %w", err)
		}
	}
	return s, nil
}

func configuredLimits(cfg conf.Admission, down int) (admission.Limits, error) {
	d := limit.PerSecond(down)
	for _, l := range []limit.Limit{
		cfg.IP, cfg.DeviceConnect, cfg.TenantConnect, cfg.AuthFailures, cfg.Resolve, cfg.ResolvePerProduct,
		cfg.Uplink, cfg.UplinkBytes, cfg.GatewayUplink, cfg.GatewayUplinkBytes, d,
	} {
		if err := l.Validate(); err != nil {
			return admission.Limits{}, fmt.Errorf("准入控制限额: %w", err)
		}
	}
	return admission.Limits{
		AuthFailures:       admission.Limit(cfg.AuthFailures),
		Resolve:            admission.Limit(cfg.Resolve),
		ResolvePerProduct:  admission.Limit(cfg.ResolvePerProduct),
		Uplink:             admission.Limit(cfg.Uplink),
		UplinkBytes:        admission.Limit(cfg.UplinkBytes),
		GatewayUplink:      admission.Limit(cfg.GatewayUplink),
		GatewayUplinkBytes: admission.Limit(cfg.GatewayUplinkBytes),
		Downlink:           admission.Limit(d),
	}, nil
}

// Limits 提供给进程内令牌桶和失败窗口的参数。
func (s *Store) Limits() admission.Limits { return s.limits }

func (s *Store) allow(ctx context.Context, key string, rule limit.Limit) bool {
	op, done := context.WithTimeout(ctx, s.timeout)
	defer done()
	res, err := limit.Allow(op, s.limiter, key, rule)
	if err != nil {
		s.log.Failure(ctx, "admission_limit", err)
		return false
	}
	return res.Allowed
}

// AllowIP 对可信来源地址执行跨节点限速。
func (s *Store) AllowIP(ctx context.Context, ip netip.Addr) bool {
	return s.allow(ctx, "ip:{"+ip.String()+"}", s.settings.IP)
}

func deviceKey(d biz.Device) string {
	return idgen.Compact(d.TenantID) + ":{" + d.ClientID() + "}"
}

// AllowDevice 只对通过验签的设备执行连接频率限制。
func (s *Store) AllowDevice(ctx context.Context, d biz.Device) bool {
	return s.allow(ctx, "dev:"+deviceKey(d), s.settings.DeviceConnect)
}

// AllowTenant 限制同一租户的整体上线频率。
func (s *Store) AllowTenant(ctx context.Context, d biz.Device) bool {
	return s.allow(ctx, "tenant:{"+idgen.Compact(d.TenantID)+"}", s.settings.TenantConnect)
}

// Banned 读取临时封禁。存储故障时按未封禁处理，后续会话登记仍须成功。
func (s *Store) Banned(ctx context.Context, d biz.Device) bool {
	op, done := context.WithTimeout(ctx, s.timeout)
	defer done()
	n, err := s.client.Exists(op, prefix+"ban:"+deviceKey(d)).Result()
	if err != nil {
		s.log.Failure(ctx, "admission_read_ban", err)
		return false
	}
	return n > 0
}

// Ban 按设备协议 §11.6 写入固定 60 秒的临时封禁。
func (s *Store) Ban(ctx context.Context, d biz.Device) {
	op, done := context.WithTimeout(ctx, s.timeout)
	defer done()
	if err := s.client.Set(op, prefix+"ban:"+deviceKey(d), "1", time.Minute).Err(); err != nil {
		s.log.Failure(ctx, "admission_write_ban", err)
	}
}
