// Package admission 管理 MQTT 认证前后的准入、回源名额和单连接流控。
package admission

import (
	"context"
	"net/netip"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Limit 表示一个周期内允许的次数或字节数，以及可积累的突发量。
type Limit struct {
	Rate, Burst int
	Period      time.Duration
}

func (l Limit) bucket() *rate.Limiter {
	return rate.NewLimiter(rate.Limit(float64(l.Rate)/l.Period.Seconds()), l.Burst)
}

// Limits 是进程内限额。每次上线独立初始化连接的上行和下行名额。
type Limits struct {
	AuthFailures, Resolve, ResolvePerProduct               Limit
	Uplink, UplinkBytes, GatewayUplink, GatewayUplinkBytes Limit
	Downlink                                               Limit
}

// Store 提供跨节点准入、本地部署的黑名单及已校验的限流参数。
type Store interface {
	Limits() Limits
	AllowIP(ctx context.Context, ip netip.Addr) bool
	AllowDevice(ctx context.Context, d biz.Device) bool
	AllowTenant(ctx context.Context, d biz.Device) bool
	Banned(ctx context.Context, d biz.Device) bool
	Ban(ctx context.Context, d biz.Device)
	Blocked(k biz.Key, ip netip.Addr) bool
	Run(ctx context.Context, kick func()) error
}

const cacheCapacity = 100_000

type origin struct {
	key biz.Key
	ip  netip.Addr
}

type failures struct {
	events window
	burst  *rate.Limiter
}

// Gate 由同节点所有传输共享。认证失败按 ClientId 和来源 IP 隔离，回源名额以产品为单位隔离。
type Gate struct {
	store     Store
	clk       clock.Clock
	limits    Limits
	failureMu sync.Mutex
	failures  recent[origin, *failures]
	resolveMu sync.Mutex
	global    *sourceBucket
	products  recent[string, *sourceBucket]
}

// New 以已经校验过的策略创建准入控制器。
func New(store Store, clk clock.Clock) *Gate {
	l := store.Limits()
	return &Gate{
		store: store, clk: clk, limits: l, global: newSourceBucket(l.Resolve),
		failures: newRecent[origin, *failures](cacheCapacity),
		products: newRecent[string, *sourceBucket](cacheCapacity),
	}
}

func remoteIP(remote string) netip.Addr {
	addr, err := netip.ParseAddrPort(remote)
	if err != nil {
		return netip.Addr{}
	}
	return addr.Addr().Unmap().WithZone("")
}

// Preflight 顺序检查黑名单、IP 连接速率与该来源的失败窗口，不读取设备状态。
func (g *Gate) Preflight(ctx context.Context, k biz.Key, remote string) biz.Result {
	ip := remoteIP(remote)
	if !ip.IsValid() {
		return biz.BadProtocol
	}
	if g.store.Blocked(k, ip) {
		return biz.Banned
	}
	if ctx.Err() != nil {
		return biz.Aborted
	}
	if !g.store.AllowIP(ctx, ip) {
		return biz.RateLimited
	}
	g.failureMu.Lock()
	defer g.failureMu.Unlock()
	if stats, ok := g.failures.get(origin{k, ip}); ok {
		now := g.clk.Now()
		limit := g.limits.AuthFailures
		if stats.events.full(now, limit.Rate, limit.Period) || stats.burst.TokensAt(now) < 1 {
			return biz.RateLimited
		}
	}
	return biz.Accepted
}

// Failure 只在认证失败后调用。失败次数从窗口移除后同一来源可再次尝试。
func (g *Gate) Failure(k biz.Key, remote string) {
	ip := remoteIP(remote)
	if !ip.IsValid() {
		return
	}
	g.failureMu.Lock()
	defer g.failureMu.Unlock()
	id := origin{k, ip}
	stats, ok := g.failures.get(id)
	if !ok {
		stats = &failures{burst: g.limits.AuthFailures.bucket()}
		g.failures.add(id, stats)
	}
	now := g.clk.Now()
	stats.events.record(now, g.limits.AuthFailures.Rate)
	stats.burst.AllowN(now, 1)
}

// Device 在认证通过后检查短期封禁、设备频率和租户频率。只有设备本身超限时才写封禁键。
func (g *Gate) Device(ctx context.Context, d biz.Device) biz.Result {
	if ctx.Err() != nil {
		return biz.Aborted
	}
	if g.store.Banned(ctx, d) {
		return biz.RateLimited
	}
	if !g.store.AllowDevice(ctx, d) {
		g.Ban(ctx, d)
		return biz.RateLimited
	}
	if !g.store.AllowTenant(ctx, d) {
		return biz.RateLimited
	}
	return biz.Accepted
}

// Ban 阻止超过连接频率或持续上行超限的设备在 60 秒内重连。
func (g *Gate) Ban(ctx context.Context, d biz.Device) { g.store.Ban(ctx, d) }

// Blocked 供黑名单更新后扫描现有会话使用，不扣减连接和认证名额。
func (g *Gate) Blocked(k biz.Key, remote string) bool { return g.store.Blocked(k, remoteIP(remote)) }

// Run 热加载部署黑名单，成功替换后让会话管理器扫描并断开命中项。
func (g *Gate) Run(ctx context.Context, kick func()) error { return g.store.Run(ctx, kick) }
