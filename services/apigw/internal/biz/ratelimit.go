package biz

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现分层限流的维度与阈值选择（设计第 8.6 节、D9）：IP（全部请求，认证前）→ 匿名路由 IP（登录类与刷新类分开计数）→
// 租户（代租户取目标租户）→ 用户或应用（应用取 rate_limit，为空取 app_default）。由粗到细，被细粒度层拒绝的请求在粗粒度层
// 多计一次（GCRA 不回滚），可接受。AK 回源层（akres）由 T3 的 AccessKeys 在回源前判定，不在此处。

// RateLimitLayer 是限流层名：既是限流键的维度前缀，也决定 data 层使用的限流器（指标 limiter 标签为 apigw_<层>）。
type RateLimitLayer string

// 限流层（设计第 8.6 节）。
const (
	LayerIP          RateLimitLayer = "ip"
	LayerAnonymous   RateLimitLayer = "anon"
	LayerAnonRefresh RateLimitLayer = "anon_refresh"
	LayerTenant      RateLimitLayer = "tenant"
	LayerUser        RateLimitLayer = "user"
	LayerApp         RateLimitLayer = "app"
)

// appRateLimitPeriod 是 App.rate_limit 的周期：requests_per_second 以秒计。
const appRateLimitPeriod = time.Second

// RateLimitLayers 是由 RateLimits 使用的全部限流层（data 层为每层创建一个限流器）。
var RateLimitLayers = []RateLimitLayer{LayerIP, LayerAnonymous, LayerAnonRefresh, LayerTenant, LayerUser, LayerApp}

// RateLimitConfig 是各层的阈值（配置 ratelimit.*）。
type RateLimitConfig struct {
	// IP 为全部北向请求按客户端 IP 的限额。
	IP Limit
	// AnonymousIP 为登录类匿名路由按 IP 的限额。
	AnonymousIP Limit
	// AnonymousRefreshIP 为刷新类匿名路由按 IP 的限额。
	AnonymousRefreshIP Limit
	// Tenant 为每租户限额。
	Tenant Limit
	// User 为每用户限额。
	User Limit
	// AppDefault 为应用未设置 rate_limit 时的限额。
	AppDefault Limit
}

func (c RateLimitConfig) validate() error {
	for _, l := range []Limit{c.IP, c.AnonymousIP, c.AnonymousRefreshIP, c.Tenant, c.User, c.AppDefault} {
		if l.Rate <= 0 || l.Burst <= 0 || l.Period <= 0 {
			return errors.New("apigw: 限流阈值的 rate、burst、period 须为正数")
		}
	}
	return nil
}

// errBadPrincipal 表示限流阶段收到无法限流的主体（既不是用户也不是应用，或缺少租户、ID），属于实现缺陷，fail closed。
var errBadPrincipal = errorx.Internal(errorx.ReasonInternal, "限流阶段收到非法主体")

// RateLimits 是分层限流用例：IP 层由 HTTP 链在认证之前调用（AllowIP），匿名、租户、用户与应用层由认证中间件调用
// （实现 service.RequestLimiter）。可并发使用。
type RateLimits struct {
	limiter RateLimiter
	cfg     RateLimitConfig
}

// NewRateLimits 创建分层限流用例。
func NewRateLimits(limiter RateLimiter, cfg RateLimitConfig) (*RateLimits, error) {
	if limiter == nil {
		return nil, errors.New("apigw: 分层限流需要限流器")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &RateLimits{limiter: limiter, cfg: cfg}, nil
}

// AllowIP 按客户端 IP 限流全部北向请求（键 ip:<规范化 IP>）。
func (l *RateLimits) AllowIP(ctx context.Context, client netip.Addr) error {
	return l.limiter.Allow(ctx, LayerIP, layerKey(LayerIP, ClientIPKey(client)), l.cfg.IP)
}

// AllowAnonymous 按匿名限流类别与客户端 IP 限流匿名路由：登录类用 anon 桶，刷新类用 anon_refresh 桶；未标记的类别按登录类
// （更严）处理。
func (l *RateLimits) AllowAnonymous(ctx context.Context, class AnonymousClass, client netip.Addr) error {
	layer, limit := LayerAnonymous, l.cfg.AnonymousIP
	if class == AnonymousClassRefresh {
		layer, limit = LayerAnonRefresh, l.cfg.AnonymousRefreshIP
	}
	return l.limiter.Allow(ctx, layer, layerKey(layer, ClientIPKey(client)), limit)
}

// AllowPrincipal 依次按租户（代租户为目标租户）与用户（本人租户 + 用户）或应用（应用租户 + 应用；app 为 nil 时取
// app_default）限流。任一层超限即返回该层的 RATE_LIMITED。
func (l *RateLimits) AllowPrincipal(ctx context.Context, p *principal.Principal, app *AppRateLimit) error {
	if p == nil || p.TenantID == "" || p.ID == "" {
		return errBadPrincipal
	}
	var (
		layer RateLimitLayer
		key   string
		limit Limit
	)
	switch p.Type {
	case principal.TypeUser:
		home := p.TenantID
		if p.HomeTenantID != "" {
			home = p.HomeTenantID
		}
		layer, key, limit = LayerUser, layerKey(LayerUser, compactID(home), compactID(p.ID)), l.cfg.User
	case principal.TypeApp:
		layer, key, limit = LayerApp, layerKey(LayerApp, compactID(p.TenantID), compactID(p.ID)), l.cfg.AppDefault
		if app != nil {
			limit = Limit{Rate: app.RequestsPerSecond, Burst: app.Burst, Period: appRateLimitPeriod}
		}
	default:
		return fmt.Errorf("%w: 主体类型 %s", errBadPrincipal, p.Type)
	}
	tenantKey := layerKey(LayerTenant, compactID(p.TenantID))
	if err := l.limiter.Allow(ctx, LayerTenant, tenantKey, l.cfg.Tenant); err != nil {
		return err
	}
	return l.limiter.Allow(ctx, layer, key, limit)
}

// layerKey 返回限流键 <层>:<部分1>[:<部分2>…]（data 层再加前缀 iot:rl:apigw:）。
func layerKey(layer RateLimitLayer, parts ...string) string {
	return string(layer) + ":" + strings.Join(parts, ":")
}

// compactID 返回 ID 的紧凑形式（设计第 7.1 节：UUID 写作 32 位小写十六进制）：去掉连字符并转为小写。
func compactID(id string) string {
	return strings.ToLower(strings.ReplaceAll(id, "-", ""))
}
