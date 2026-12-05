package authz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"

	authnv1 "github.com/linxin2429/Starling/api/gen/go/iot/authn/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/internal/lru"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 授权器默认参数。
const (
	DefaultCacheSize   = 10000
	DefaultCacheTTL    = 5 * time.Minute
	DefaultLoadTimeout = 3 * time.Second
)

// Grant 是角色在租户内被授予的权限。
type Grant struct {
	// Permissions 为授权模式列表（可含通配）。
	Permissions []string
	// Version 为租户当前的权限版本（与令牌中的 perm_ver 同源）；0 表示提供方不支持版本。
	Version int64
}

// RoleProvider 按租户与角色返回权限（通常由 iam 的 gRPC 客户端实现）。
// 角色不存在时返回 NotFound 类错误或空的 Grant，二者都按「无权限」处理。
type RoleProvider interface {
	RolePermissions(ctx context.Context, tenantID, role string) (Grant, error)
}

// RoleProviderFunc 把函数适配为 RoleProvider。
type RoleProviderFunc func(ctx context.Context, tenantID, role string) (Grant, error)

// RolePermissions 实现 RoleProvider。
func (f RoleProviderFunc) RolePermissions(ctx context.Context, tenantID, role string) (Grant, error) {
	return f(ctx, tenantID, role)
}

// 授权相关的错误。
var (
	// ErrDenied 表示缺少权限码（PERMISSION_DENIED）。
	ErrDenied = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "没有执行该操作的权限")
	// ErrStalePermission 表示令牌签发后权限已变更，需要刷新令牌后重试
	// （iot.authn.v1 的 TOKEN_REFRESH_REQUIRED，类别 UNAUTHENTICATED）。
	// Authorize 返回时附带 metadata perm_version（令牌中的权限版本）。
	ErrStalePermission = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_TOKEN_REFRESH_REQUIRED,
		"权限已变更，请刷新令牌后重试")
	// ErrPermissionNotSynced 表示权限数据落后于令牌，可稍后重试（UNAVAILABLE）。
	ErrPermissionNotSynced = errorx.Unavailable(errorx.ReasonUnavailable, "权限数据尚未同步，请稍后重试")
)

// Option 定制 Authorizer。
type Option func(*Authorizer)

// WithCacheSize 设置角色权限缓存的条目上限，默认 DefaultCacheSize。
func WithCacheSize(n int) Option { return func(a *Authorizer) { a.cacheSize = n } }

// WithCacheTTL 设置角色权限缓存的有效期，默认 DefaultCacheTTL；令牌不带 perm_ver 时这是唯一的失效手段。
func WithCacheTTL(d time.Duration) Option { return func(a *Authorizer) { a.cacheTTL = d } }

// WithLoadTimeout 设置单次从 RoleProvider 加载角色权限的超时，默认 DefaultLoadTimeout。
// 加载与发起请求的调用方解耦（并发请求合并为一次加载），因此使用独立超时而不是调用方的 ctx 截止时间。
func WithLoadTimeout(d time.Duration) Option { return func(a *Authorizer) { a.loadTimeout = d } }

// WithClock 注入时钟（用于缓存过期）。
func WithClock(c clock.Clock) Option { return func(a *Authorizer) { a.clk = c } }

// WithMetrics 注入授权指标。
func WithMetrics(m *Metrics) Option { return func(a *Authorizer) { a.metrics = m } }

// WithoutPlatformAdminBypass 关闭平台管理员旁路，平台管理员也按角色判定。
func WithoutPlatformAdminBypass() Option { return func(a *Authorizer) { a.adminBypass = false } }

// WithStrictServiceScopes 要求内部服务主体必须在令牌中携带 Scopes，未携带时拒绝；
// 默认情况下未携带 Scopes 的内部服务主体视为受信任的平台组件而放行。
func WithStrictServiceScopes() Option { return func(a *Authorizer) { a.strictService = true } }

// Authorizer 实现 grpcx.Authorizer：
//
//   - 平台管理员（用户主体）旁路；
//   - 用户：各角色权限的并集；
//   - 应用：角色权限并集与令牌 Scopes 的交集；
//   - 内部服务：按令牌 Scopes 判定，未携带时放行（严格模式下拒绝）；
//   - 设备及未知类型：拒绝。
//
// 角色权限按「租户 + 角色 + 令牌 perm_ver」缓存；同时按租户记录观测到的最大权限版本，
// 令牌的 perm_ver 小于该版本时（无论缓存是否命中）直接返回 ErrStalePermission。
//
// 观测到的版本来自两处：本副本从 RoleProvider 加载到的 Grant.Version，以及 ObserveVersion。
// 单个副本只有在加载过新版本后才知道权限已变更；要满足 SEC-40「权限变更后旧令牌立即失效」，
// 每个副本都必须订阅 iam 的权限变更事件，并调用 ObserveVersion（事件带新版本时）或 Invalidate。
// 未订阅时，旧令牌在本副本最长可沿用旧权限 cacheTTL（默认 5 分钟）。
type Authorizer struct {
	provider      RoleProvider
	cacheSize     int
	cacheTTL      time.Duration
	loadTimeout   time.Duration
	clk           clock.Clock
	metrics       *Metrics
	adminBypass   bool
	strictService bool

	roles  *lru.Cache[roleKey, *Set]
	scopes *lru.Cache[string, *Set]
	group  singleflight.Group

	// verMu 保护 versions 的「读取—比较—写入」，保证记录的版本只增不减。
	verMu    sync.Mutex
	versions *lru.Cache[string, int64] // 租户 → 观测到的最大权限版本（不过期，按 LRU 淘汰）

	// beforeWait 仅供测试：调用方加入 singleflight 后、开始等待结果前调用。
	beforeWait func()
}

type roleKey struct {
	tenant  string
	role    string
	version int64
}

func (k roleKey) String() string {
	return k.tenant + "\x00" + k.role + "\x00" + strconv.FormatInt(k.version, 10)
}

// New 创建授权器。provider 为 nil 时所有依赖角色的判定都会失败（fail closed）。
func New(provider RoleProvider, opts ...Option) *Authorizer {
	a := &Authorizer{
		provider:    provider,
		cacheSize:   DefaultCacheSize,
		cacheTTL:    DefaultCacheTTL,
		loadTimeout: DefaultLoadTimeout,
		clk:         clock.Real(),
		adminBypass: true,
	}
	for _, o := range opts {
		o(a)
	}
	a.roles = lru.New[roleKey, *Set](a.cacheSize, a.cacheTTL, a.clk)
	a.scopes = lru.New[string, *Set](a.cacheSize, a.cacheTTL, a.clk)
	a.versions = lru.New[string, int64](a.cacheSize, 0, a.clk)
	if a.loadTimeout <= 0 {
		a.loadTimeout = DefaultLoadTimeout
	}
	return a
}

// Authorize 判定主体是否具备权限码 permission；返回 nil 表示允许。
func (a *Authorizer) Authorize(ctx context.Context, p *principal.Principal, permission string) error {
	err := a.authorize(ctx, p, permission)
	a.metrics.decision(err)
	return err
}

func (a *Authorizer) authorize(ctx context.Context, p *principal.Principal, permission string) error {
	if p == nil {
		return errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	perm, err := Parse(permission)
	if err != nil {
		return errorx.Internal(errorx.ReasonInternal, "接口声明的权限码非法").WithCause(err).
			WithMetadata("permission", permission)
	}
	denied := ErrDenied.WithMetadata("permission", permission)
	switch p.Type {
	case principal.TypeUser:
		if p.PlatformAdmin && a.adminBypass {
			return nil
		}
		return a.checkRoles(ctx, p, perm, denied)
	case principal.TypeApp:
		scopes, err := a.scopeSet(p.Scopes)
		if err != nil {
			return err
		}
		if !scopes.Allows(perm) {
			return denied.WithMetadata("check", "scope")
		}
		return a.checkRoles(ctx, p, perm, denied)
	case principal.TypeService:
		if len(p.Scopes) == 0 {
			if a.strictService {
				return denied.WithMetadata("check", "scope")
			}
			return nil
		}
		scopes, err := a.scopeSet(p.Scopes)
		if err != nil {
			return err
		}
		if !scopes.Allows(perm) {
			return denied.WithMetadata("check", "scope")
		}
		return nil
	default:
		return denied.WithMetadata("principal_type", p.Type.String())
	}
}

// checkRoles 判断任一角色授予权限；所有角色都未授予时，若加载过程中出现错误则返回该错误（fail closed）。
func (a *Authorizer) checkRoles(ctx context.Context, p *principal.Principal, perm Permission,
	denied *errorx.Error,
) error {
	if p.TenantID == "" {
		return denied.WithMetadata("check", "tenant")
	}
	var firstErr error
	for i, role := range p.Roles {
		if role == "" || slices.Contains(p.Roles[:i], role) {
			continue
		}
		set, err := a.roleSet(ctx, p.TenantID, role, p.PermVersion)
		if err != nil {
			if isCallerDone(err) || errors.Is(err, ErrStalePermission) {
				return err // 调用方已取消 / 超时，或令牌已过期：继续判定其他角色没有意义
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if set.Allows(perm) {
			return nil
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return denied.WithMetadata("check", "role")
}

// roleSet 返回角色的权限集合（经版本校验、缓存与 singleflight）。
func (a *Authorizer) roleSet(ctx context.Context, tenant, role string, version int64) (*Set, error) {
	key := roleKey{tenant: tenant, role: role, version: version}
	if err := a.checkVersion(key); err != nil {
		return nil, err
	}
	if set, ok := a.roles.Get(key); ok {
		a.metrics.cache(true)
		return set, nil
	}
	a.metrics.cache(false)
	// 加载使用脱离调用方取消信号的独立超时：合并进来的其他请求不受首个调用方取消的影响；
	// 每个调用方按自己的 ctx 等待结果。加载 goroutine 由 singleflight 持有，最长存活 loadTimeout。
	ch := a.group.DoChan(key.String(), func() (any, error) {
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.loadTimeout)
		defer cancel()
		return a.load(lctx, key)
	})
	if a.beforeWait != nil {
		a.beforeWait()
	}
	select {
	case <-ctx.Done():
		return nil, errorx.From(ctx.Err())
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		set, _ := r.Val.(*Set)
		return set, nil
	}
}

// checkVersion 在令牌版本低于本租户已观测到的最大版本时返回 ErrStalePermission（不论缓存是否命中）。
func (a *Authorizer) checkVersion(key roleKey) error {
	if key.version <= 0 {
		return nil
	}
	latest, ok := a.versions.Get(key.tenant)
	if ok && latest > key.version {
		return ErrStalePermission.WithMetadata("perm_version", strconv.FormatInt(key.version, 10))
	}
	return nil
}

// ObserveVersion 记录租户的最新权限版本（只增不减），之后 perm_ver 更小的令牌一律返回 ErrStalePermission。
// 收到携带新版本号的权限变更事件时调用；同时会清除该租户的角色权限缓存。
func (a *Authorizer) ObserveVersion(tenantID string, version int64) {
	if a.observe(tenantID, version) {
		a.Invalidate(tenantID)
	}
}

// ObserveVersionBounded 是 ObserveVersion 的受限版本，供权限变更广播的订阅器使用（ADR-0026）：
//
//   - 已有基准 cur 且 cur < version ≤ cur + maxJump（maxJump ≤ 0 表示不限）时提升版本并清缓存，返回 true；
//   - version ≤ cur 时无操作，返回 false；
//   - 没有基准，或跳变超过 maxJump 时只清除该租户的角色权限缓存、不提升版本，返回 false：
//     基准由下一次从 RoleProvider 加载到的 Grant.Version 建立。由此误发或伪造的超大版本不会让租户的全部令牌持续被判陈旧。
func (a *Authorizer) ObserveVersionBounded(tenantID string, version, maxJump int64) bool {
	if tenantID == "" || version <= 0 {
		return false
	}
	a.verMu.Lock()
	cur, ok := a.versions.Get(tenantID)
	switch {
	case ok && cur >= version:
		a.verMu.Unlock()
		return false
	case ok && (maxJump <= 0 || version-cur <= maxJump):
		a.versions.Add(tenantID, version)
		a.verMu.Unlock()
		a.Invalidate(tenantID)
		return true
	default:
		a.verMu.Unlock()
		a.Invalidate(tenantID)
		return false
	}
}

// observe 把租户版本提升到 version，返回是否发生了变化。
func (a *Authorizer) observe(tenantID string, version int64) bool {
	if tenantID == "" || version <= 0 {
		return false
	}
	a.verMu.Lock()
	defer a.verMu.Unlock()
	if cur, ok := a.versions.Get(tenantID); ok && cur >= version {
		return false
	}
	a.versions.Add(tenantID, version)
	return true
}

func (a *Authorizer) load(ctx context.Context, key roleKey) (*Set, error) {
	if a.provider == nil {
		return nil, errorx.Internal(errorx.ReasonInternal, "未配置角色权限提供方")
	}
	g, err := a.provider.RolePermissions(ctx, key.tenant, key.role)
	switch {
	case errorx.IsCode(err, errorx.CodeNotFound):
		g = Grant{}
	case err != nil:
		// 提供方的错误（含其自身的认证 / 超时错误）不直接透传给调用方，统一视为依赖不可用。
		return nil, errorx.Unavailable(errorx.ReasonUnavailable, "权限服务暂不可用").WithCause(
			fmt.Errorf("authz: 加载角色 %s 的权限: %w", key.role, err))
	}
	a.observe(key.tenant, g.Version)
	if key.version > 0 && g.Version > 0 {
		if g.Version > key.version {
			return nil, ErrStalePermission.WithMetadata("perm_version", strconv.FormatInt(key.version, 10))
		}
		if g.Version < key.version {
			return nil, ErrPermissionNotSynced
		}
	}
	set, err := NewSet(g.Permissions...)
	if err != nil {
		return nil, errorx.Internal(errorx.ReasonInternal, "角色权限数据非法").WithCause(err).
			WithMetadata("role", key.role)
	}
	a.roles.Add(key, set)
	return set, nil
}

// isCallerDone 判断错误是否表示调用方自身已取消或超时。
func isCallerDone(err error) bool {
	return errorx.IsCode(err, errorx.CodeCanceled) || errorx.IsCode(err, errorx.CodeDeadlineExceeded)
}

// scopeSet 编译并缓存主体 Scopes；Scopes 为空时返回空集合（不授予任何权限）。
func (a *Authorizer) scopeSet(scopes []string) (*Set, error) {
	if len(scopes) == 0 {
		return &Set{}, nil
	}
	key := strings.Join(scopes, "\x00")
	if set, ok := a.scopes.Get(key); ok {
		return set, nil
	}
	set, err := NewSet(scopes...)
	if err != nil {
		return nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "调用凭据中的权限范围非法").WithCause(err)
	}
	a.scopes.Add(key, set)
	return set, nil
}

// Invalidate 清除指定租户的全部角色权限缓存，返回清除的条目数。
//
// 收到 iam 权限变更事件时，每个副本都要调用（事件带新版本号时优先调用 ObserveVersion，它同时会清缓存）；
// 只在部分副本上调用无法满足 SEC-40。已观测到的租户版本不会被清除（版本只增不减），以免并发加载回填旧数据后
// 旧令牌重新生效；需要整体重置时使用 Purge。
func (a *Authorizer) Invalidate(tenantID string) int {
	return a.roles.RemoveFunc(func(k roleKey) bool { return k.tenant == tenantID })
}

// Purge 清空全部缓存与已观测到的租户版本。
func (a *Authorizer) Purge() {
	a.verMu.Lock()
	a.versions.Purge()
	a.verMu.Unlock()
	a.roles.Purge()
	a.scopes.Purge()
}

// Metrics 是授权器指标；同一个 Registerer 只应创建一次，多个授权器可共用。
type Metrics struct {
	decisions *prometheus.CounterVec
	cacheReqs *prometheus.CounterVec
}

// NewMetrics 创建并注册授权指标：iot_authz_decisions_total{result}、iot_authz_cache_requests_total{result}。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	m := &Metrics{
		decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "authz", Name: "decisions_total",
			Help: "授权判定次数，result 为 allow / deny / error。",
		}, []string{"result"}),
		cacheReqs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "authz", Name: "cache_requests_total",
			Help: "角色权限缓存查询次数，result 为 hit / miss。",
		}, []string{"result"}),
	}
	for _, c := range []prometheus.Collector{m.decisions, m.cacheReqs} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("authz: 注册指标: %w", err)
		}
	}
	return m, nil
}

func (m *Metrics) decision(err error) {
	if m == nil {
		return
	}
	result := "allow"
	switch {
	case err == nil:
	case errorx.IsCode(err, errorx.CodePermissionDenied):
		result = "deny"
	default:
		result = "error"
	}
	m.decisions.WithLabelValues(result).Inc()
}

func (m *Metrics) cache(hit bool) {
	if m == nil {
		return
	}
	result := "miss"
	if hit {
		result = "hit"
	}
	m.cacheReqs.WithLabelValues(result).Inc()
}
