package biz

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现 AK/SK 认证的领域逻辑（设计第 5.2、7.2、8.5 节，D7）：AK 格式预检、带缓存的解析用例（缓存 → 租户段预过滤 →
// 回源限额 → 按 AK、失效代数与客户端 IP 合并的回源 → 写入缓存）、签名后的来源 IP 白名单判定与应用主体构造。签名本身由 service 层的
// authn.AKSKVerifier 校验。

// access_key_resolves 的 result（设计第 14 节）。
const (
	ResolveFound            = "found"
	ResolveNotFound         = "not_found"
	ResolveUnavailable      = "unavailable"
	ResolveError            = "error"
	ResolvePrecheckRejected = "precheck_rejected"
	ResolveThrottled        = "throttled"
)

// AK 格式（ADR-0025）：ak1-{租户 ID 的 32 位紧凑小写十六进制}-{16 字节随机数的小写 base32，无填充}，总长 63。
const (
	accessKeyPrefix    = "ak1-"
	accessKeyTenantLen = 32
	accessKeyRandomLen = 26
	accessKeyLen       = len(accessKeyPrefix) + accessKeyTenantLen + 1 + accessKeyRandomLen
)

// redacted 是 SK 在任何格式化输出中的替代文本。
const redacted = "******"

var (
	// ErrAccessKeyUnavailable 表示 AK 解析不可用（iam 或 KMS 故障、回源超时或出错；503，Retry-After 1），不伪装为签名错误。
	ErrAccessKeyUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "AccessKey 解析暂不可用，请稍后重试").
				WithMetadata(MetadataRetryAfterSeconds, "1")
	// ErrAccessKeyResolveThrottled 表示超过每副本 AK 回源的全局限额（503，Retry-After 取令牌桶的等待时长）。
	ErrAccessKeyResolveThrottled = errorx.Unavailable(errorx.ReasonUnavailable, "AccessKey 解析繁忙，请稍后重试")
)

// SecretKey 是应用的 SK 明文（HMAC 密钥）。它的全部格式化输出（fmt 的各个动词、slog、JSON）都是 ******，
// 避免随结构体被写进日志或错误消息；需要原始字节时显式转换为 []byte。
type SecretKey []byte

// String 实现 fmt.Stringer。
func (SecretKey) String() string { return redacted }

// GoString 实现 fmt.GoStringer。
func (SecretKey) GoString() string { return redacted }

// Format 实现 fmt.Formatter：任何动词都输出 ******。
func (SecretKey) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// LogValue 实现 slog.LogValuer。
func (SecretKey) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalJSON 实现 json.Marshaler。
func (SecretKey) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// AppRateLimit 是应用的限流参数（App.rate_limit，设计第 8.6 节「应用」层）；Burst 已按「0 取 rps」规范化。
type AppRateLimit struct {
	RequestsPerSecond int
	Burst             int
}

// AccessKeyGrant 是一次 ResolveAccessKey 的结果（AK 缓存条目）：签名校验与应用主体所需的全部信息。
type AccessKeyGrant struct {
	// AccessKey 为 AK 字符串。
	AccessKey string
	// AccessKeyRef 为密钥记录的内部 UUID，不含 AK 或 SK。
	AccessKeyRef string
	// AppRevision 是解析时的应用修订，供后端核对密钥与授权。
	AppRevision int64
	// TenantID 为应用所属租户（与 AK 的租户段一致）。
	TenantID uuid.UUID
	// AppID 为应用 ID（应用主体的 ID）。
	AppID string
	// AppName 为应用显示名（主体 Name）。
	AppName string
	// Secret 为 SK 明文。
	Secret SecretKey
	// Roles 为应用的角色编码。
	Roles []string
	// Scopes 为应用的权限范围。
	Scopes []string
	// DataScope 为合成后的数据范围。
	DataScope principal.DataScope
	// OrgIDs 为数据范围涉及的部门。
	OrgIDs []string
	// IPAllowlist 为调用来源 IP 白名单（已规范化的前缀）；为空表示不限制。
	IPAllowlist []netip.Prefix
	// RateLimit 为应用限流参数；nil 表示使用 ratelimit.app_default。
	RateLimit *AppRateLimit
	// ExpireTime 为 AK 的过期时间；零值表示长期有效。缓存不越过该时间。
	ExpireTime time.Time
}

// ParseAccessKeyTenant 解析 AK 中的租户段（ADR-0025）；前缀、长度、租户段（32 位小写十六进制）或随机段（小写 base32）
// 不符时返回 false：这类 AK 不可能由 iam 签发，直接判为签名无效，不查缓存也不回源。
func ParseAccessKeyTenant(accessKey string) (uuid.UUID, bool) {
	if len(accessKey) != accessKeyLen || !strings.HasPrefix(accessKey, accessKeyPrefix) {
		return uuid.Nil, false
	}
	tenant := accessKey[len(accessKeyPrefix) : len(accessKeyPrefix)+accessKeyTenantLen]
	rest := accessKey[len(accessKeyPrefix)+accessKeyTenantLen:]
	if rest[0] != '-' || !isLowerHex(tenant) || !isLowerBase32(rest[1:]) {
		return uuid.Nil, false
	}
	var id uuid.UUID
	if _, err := hex.Decode(id[:], []byte(tenant)); err != nil {
		return uuid.Nil, false
	}
	return id, true
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isLowerBase32(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < 'a' || c > 'z') && (c < '2' || c > '7') {
			return false
		}
	}
	return true
}

// CheckAppSource 判定来源 IP 是否在应用的 IP 白名单内（签名校验通过之后、占用 nonce 之前，D7）：白名单为空表示不限制；
// 来源 IP 无效或不在任何前缀内返回 APP_IP_DENIED。
func CheckAppSource(g AccessKeyGrant, client netip.Addr) error {
	if len(g.IPAllowlist) == 0 {
		return nil
	}
	if !client.IsValid() {
		return ErrAppIPDenied
	}
	client = client.Unmap()
	for _, p := range g.IPAllowlist {
		if p.Contains(client) {
			return nil
		}
	}
	return ErrAppIPDenied
}

// ClientIPKey 返回按客户端 IP 计数时使用的键（设计第 7.1 节）：IPv4 与 IPv4 映射地址取 IPv4 原样，IPv6 聚合到 /64，
// 无效地址为 unknown。限流键与 AK 回源的合并键共用这一规范化。
func ClientIPKey(client netip.Addr) string {
	switch {
	case !client.IsValid():
		return "unknown"
	case client.Unmap().Is4():
		return client.Unmap().String()
	default:
		p, _ := client.WithZone("").Prefix(64) // IPv6 的 /64 前缀不会出错
		return p.String()
	}
}

// AppPrincipal 构造应用主体（设计第 5.2 节、iam ResolveAccessKey 契约）：ID 取 app_id（不是 AK），PermVersion 为 0。
func AppPrincipal(g AccessKeyGrant) *principal.Principal {
	return &principal.Principal{
		Type:         principal.TypeApp,
		AccessKeyRef: g.AccessKeyRef,
		AppRevision:  g.AppRevision,
		ID:           g.AppID,
		Name:         g.AppName,
		TenantID:     g.TenantID.String(),
		Roles:        slices.Clone(g.Roles),
		DataScope:    g.DataScope,
		OrgIDs:       slices.Clone(g.OrgIDs),
		Scopes:       slices.Clone(g.Scopes),
	}
}

// AccessKeysConfig 是 AK 解析用例的参数。
type AccessKeysConfig struct {
	// TTL 为缓存条目的有效期上限（access_key_cache.ttl），另不越过 expire_time。
	TTL time.Duration
}

// AccessKeys 是带缓存的 AK 解析用例（D7）。可并发使用。
type AccessKeys struct {
	cache    AccessKeyCache
	resolver AccessKeyResolver
	precheck TenantPrechecker
	limits   ResolveLimiter
	metrics  AccessKeyMetrics
	clock    clock.Clock
	cfg      AccessKeysConfig
	flights  singleflight.Group
	// joined 是测试钩子：请求加入或发起共享调用（DoChan 返回）之后调用；生产中为 nil。并发测试据此确认等待者已进入
	// 共享调用，缓存未命中本身无法证明这一点。
	joined func()
}

// NewAccessKeys 创建 AK 解析用例。
func NewAccessKeys(cache AccessKeyCache, resolver AccessKeyResolver, precheck TenantPrechecker, limits ResolveLimiter,
	metrics AccessKeyMetrics, clk clock.Clock, cfg AccessKeysConfig,
) (*AccessKeys, error) {
	if cache == nil || resolver == nil || precheck == nil || limits == nil || metrics == nil || clk == nil {
		return nil, errors.New("apigw: AK 解析需要缓存、回源、预过滤、回源限额、指标与时钟")
	}
	if cfg.TTL <= 0 {
		return nil, errors.New("apigw: AK 缓存有效期必须为正数")
	}
	return &AccessKeys{
		cache: cache, resolver: resolver, precheck: precheck, limits: limits, metrics: metrics, clock: clk, cfg: cfg,
	}, nil
}

// Lookup 返回 AK 的解析结果（设计第 5.2 节）：格式不符 → SIGNATURE_INVALID；缓存命中直接返回；未命中时先记下失效代数，
// 再按 AK、失效代数与客户端 IP（IPv4 原样、IPv6 /64）合并并发，共享调用依次执行二次查缓存、租户段预过滤、回源限额与
// 回源。失效之后到达的请求不加入失效之前开始的共享调用；不同 IP 的请求各自回源，一个 IP 的 akres 超限不会让其他 IP 的
// 请求得到 429。共享调用与请求解耦：本请求的 ctx 取消或到期时立即返回 ctx 错误，不影响共享调用与其他等待者，结果照常
// 写入缓存。client 为 SEC-67 还原的客户端 IP（akres 层限额的键）。
func (k *AccessKeys) Lookup(ctx context.Context, accessKey string, client netip.Addr) (AccessKeyGrant, error) {
	tenant, ok := ParseAccessKeyTenant(accessKey)
	if !ok {
		return AccessKeyGrant{}, ErrSignatureInvalid
	}
	if g, ok := k.cache.Get(accessKey); ok {
		return g, nil
	}
	// AK、代数的十进制与规范化 IP 都不含 |，拼接不会产生歧义
	gen := k.cache.Generation()
	key := accessKey + "|" + strconv.FormatUint(gen, 10) + "|" + ClientIPKey(client)
	shared := context.WithoutCancel(ctx)
	ch := k.flights.DoChan(key, func() (any, error) {
		return k.resolve(shared, accessKey, tenant, client, gen)
	})
	if k.joined != nil {
		k.joined()
	}
	select {
	case <-ctx.Done():
		return AccessKeyGrant{}, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return AccessKeyGrant{}, res.Err
		}
		g, _ := res.Val.(AccessKeyGrant) // resolve 成功时一定返回 AccessKeyGrant
		return g, nil
	}
}

// resolve 是一次共享的未命中处理：二次查缓存 → 预过滤（不在表中或已停用的租户不回源）→ akres 层（按本组的客户端 IP）
// → 全局令牌桶 → 回源 → 写入缓存（有效期 min(now + ttl, expire_time)；gen 为合并之前记下的失效代数，此后发生过失效
// 则不写入）。
func (k *AccessKeys) resolve(ctx context.Context, accessKey string, tenant uuid.UUID, client netip.Addr, gen uint64,
) (AccessKeyGrant, error) {
	// singleflight 只合并时间上重叠的调用：Get 未命中之后、DoChan 之前上一个共享调用可能已写入缓存并结束，
	// 这里再查一次，避免重复消耗预过滤、回源限额与 iam 调用。
	if g, ok := k.cache.Peek(accessKey); ok {
		return g, nil
	}
	pre, err := k.precheck.PrecheckTenant(ctx, tenant)
	if err != nil {
		return AccessKeyGrant{}, err
	}
	if pre != PrecheckActive {
		k.metrics.AccessKeyResolve(ResolvePrecheckRejected)
		return AccessKeyGrant{}, ErrSignatureInvalid
	}
	if err := k.limits.AllowIP(ctx, client); err != nil {
		return AccessKeyGrant{}, err
	}
	if wait, ok := k.limits.AllowGlobal(); !ok {
		k.metrics.AccessKeyResolve(ResolveThrottled)
		secs := max(1, int64(math.Ceil(wait.Seconds())))
		return AccessKeyGrant{}, ErrAccessKeyResolveThrottled.WithMetadata(MetadataRetryAfterSeconds,
			strconv.FormatInt(secs, 10))
	}
	g, err := k.resolver.ResolveAccessKey(ctx, accessKey)
	switch {
	case errors.Is(err, ErrAccessKeyNotFound):
		k.metrics.AccessKeyResolve(ResolveNotFound)
		return AccessKeyGrant{}, ErrSignatureInvalid
	case errors.Is(err, ErrResolverUnavailable):
		k.metrics.AccessKeyResolve(ResolveUnavailable)
		return AccessKeyGrant{}, ErrAccessKeyUnavailable.WithCause(err)
	case err != nil:
		k.metrics.AccessKeyResolve(ResolveError)
		return AccessKeyGrant{}, ErrAccessKeyUnavailable.WithCause(err)
	case g.AccessKey != accessKey || g.TenantID != tenant:
		k.metrics.AccessKeyResolve(ResolveError)
		return AccessKeyGrant{}, ErrAccessKeyUnavailable.WithCause(fmt.Errorf(
			"iam 返回的 AK 或租户（%s）与请求的 AK 不一致", g.TenantID))
	}
	k.metrics.AccessKeyResolve(ResolveFound)
	now := k.clock.Now()
	expires := now.Add(k.cfg.TTL)
	if !g.ExpireTime.IsZero() && g.ExpireTime.Before(expires) {
		expires = g.ExpireTime
	}
	if expires.After(now) {
		k.cache.Put(g, expires, gen)
	}
	return g, nil
}
