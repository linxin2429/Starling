package biz

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/google/uuid"
)

// 本文件定义 AK/SK 认证的端口（设计第 5.2、15 节，T3）：AK 进程内缓存、ResolveAccessKey 回源与回源限额由 data 层实现，
// 租户段预过滤由 Guard（T2）实现。
//go:generate mockgen -source=aksk_ports.go -destination=mock/mock_aksk.go -package=mock

// 回源结果的分类标记（data 层包装后返回，biz 据此映射对外错误与 access_key_resolves 的 result）。它们是普通错误而不是
// errorx 错误：errorx 的 errors.Is 只比较 reason，无法区分同为 UNAVAILABLE 的不同来源。
var (
	// ErrAccessKeyNotFound 表示 iam 返回 ACCESS_KEY_NOT_FOUND（AK 不存在、已过期、应用已禁用、租户已停用或未开通 open_api）。
	ErrAccessKeyNotFound = errors.New("apigw: AccessKey 不存在")
	// ErrResolverUnavailable 表示 iam 或 KMS 不可用、内部错误，或回源超过 iam_internal.timeout 预算。
	ErrResolverUnavailable = errors.New("apigw: AccessKey 解析服务不可用")
)

// AccessKeyCache 是 AK 进程内缓存（设计第 7.2 节）：LRU、每条目有效期、租户索引与全局失效代数。可并发使用。
type AccessKeyCache interface {
	// Get 返回未过期的条目，并记录命中或未命中。
	Get(accessKey string) (AccessKeyGrant, bool)
	// Peek 返回未过期的条目，不记录命中或未命中，也不调整 LRU 顺序（共享回源开始时的二次检查用）。
	Peek(accessKey string) (AccessKeyGrant, bool)
	// Generation 返回当前失效代数：任何失效（列出的 AK、整个租户、清空）都使其加 1。
	Generation() uint64
	// Put 在失效代数仍等于 gen 时写入条目（有效期到 expiresAt），返回是否写入；回源期间发生过失效则不写入。
	Put(grant AccessKeyGrant, expiresAt time.Time, gen uint64) bool
}

// AccessKeyResolver 以 iam InternalService.ResolveAccessKey 回源（每次回源的 ctx 与请求解耦，总预算 iam_internal.timeout，
// 由实现设置）。AK 不存在时返回包装了 ErrAccessKeyNotFound 的错误；iam、KMS 不可用或超出预算时返回包装了
// ErrResolverUnavailable 的错误；其他错误原样返回。错误中不得含 SK。
type AccessKeyResolver interface {
	ResolveAccessKey(ctx context.Context, accessKey string) (AccessKeyGrant, error)
}

// ResolveLimiter 是缓存未命中、回源之前的回源限额（设计第 8.6 节「AK 回源」层）。
type ResolveLimiter interface {
	// AllowIP 按客户端 IP 消耗一次 akres 层配额：超限返回 RATE_LIMITED（带 retry_after_ms，对外 429）；Valkey 故障时
	// 降级到进程内，不返回存储错误。
	AllowIP(ctx context.Context, client netip.Addr) error
	// AllowGlobal 消耗一次每副本全局令牌桶：超限时 ok 为 false，retryAfter 为距可以放行的时长。
	AllowGlobal() (retryAfter time.Duration, ok bool)
}

// TenantPrechecker 是回源之前的租户段预过滤（Guard.PrecheckTenant 实现）：表未同步或 Valkey 失败返回 503 类错误。
type TenantPrechecker interface {
	PrecheckTenant(ctx context.Context, tenant uuid.UUID) (TenantPrecheck, error)
}

// AccessKeyMetrics 记录 AK 回源结果（data.Metrics 实现）。
type AccessKeyMetrics interface {
	AccessKeyResolve(result string)
}
