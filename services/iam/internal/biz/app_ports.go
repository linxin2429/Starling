package biz

import (
	"context"
	"net/netip"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义开放平台应用、访问密钥的领域模型与端口（设计文档第 7.4、8.2、8.3、9.4 节，T5）。

// 应用与访问密钥的约束（设计第 7.4、8.2 节）。
const (
	// MaxAppsPerTenant 是每个租户的应用数上限：CreateApp 在租户级锁内判定，超出返回 ErrPreconditionFailed（metadata limit）。
	MaxAppsPerTenant = 1000
	// MaxValidAccessKeys 是每个应用同时有效的访问密钥上限。
	MaxValidAccessKeys = 2
	// MaxAccessKeyLifetime 是创建访问密钥时可设定的最长有效期：3 年（与 proto ttl 上限一致）。
	MaxAccessKeyLifetime = 94608000 * time.Second
	// DefaultRotateGracePeriod 是轮换时旧密钥的默认宽限期。
	DefaultRotateGracePeriod = 24 * time.Hour
	// MaxRotateGracePeriod 是轮换宽限期的上限。
	MaxRotateGracePeriod = 7 * 24 * time.Hour
	// AccessKeyRetentionAfterExpiry 是访问密钥过期后保留的时长，之后由过期清理删除（设计第 7.4 节）。
	AccessKeyRetentionAfterExpiry = 30 * 24 * time.Hour
	// AppResourceType 是应用的资源类型（审计）。
	AppResourceType = "iam.iot/App"
	// AccessKeyResourceType 是访问密钥的资源类型（审计）。
	AccessKeyResourceType = "iam.iot/AccessKey"
	// AccessKeyResolverService 是唯一允许解析访问密钥的服务（与 internal.callers 的配置校验一致）。
	AccessKeyResolverService = "apigw"
)

// AppState 是应用状态（app.state）。AppDisabled 已是事件变化类型（events.go），状态常量带 State。
type AppState string

// 应用状态。
const (
	AppStateActive   AppState = "active"
	AppStateDisabled AppState = "disabled"
)

// AppRateLimit 是应用级限流参数（apigw 执行）；Burst 为 0 表示与 RPS 相同（库中为 NULL）。
type AppRateLimit struct {
	RPS   int32
	Burst int32
}

// App 是开放平台应用（app 表的领域表示；角色在 role_binding，由用例另行读取）。
type App struct {
	ID          uuid.UUID
	TenantID    uuid.UUID
	DisplayName string
	Description string
	State       AppState
	// Scopes 为权限范围（升序去重）；为空表示不收窄。
	Scopes []string
	// IPAllowlist 为调用来源白名单（规范化、升序去重）；为空表示不限制。
	IPAllowlist []netip.Prefix
	// RateLimit 为 nil 表示使用 apigw 的默认限流。
	RateLimit   *AppRateLimit
	OwnerUserID uuid.UUID
	// Revision 为乐观锁版本（etag），从 1 开始；密钥增删与轮换不改变它。
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
	CreatedBy string
	UpdatedBy string
}

// Clone 返回深拷贝（审计的前后值需要独立对象）。
func (a *App) Clone() *App {
	c := *a
	c.Scopes = slices.Clone(a.Scopes)
	c.IPAllowlist = slices.Clone(a.IPAllowlist)
	if a.RateLimit != nil {
		rl := *a.RateLimit
		c.RateLimit = &rl
	}
	return &c
}

// AccessKey 是应用的访问密钥（app_access_key 表的领域表示）。
type AccessKey struct {
	ID          uuid.UUID
	TenantID    uuid.UUID
	AppID       uuid.UUID
	AccessKeyID string
	// SecretCipher 为 SK 密文，只有 GetAccessKeyByAKID 与写入时非空。
	SecretCipher []byte
	// KeyVersion 为加密 SK 所用的 DEK 版本。
	KeyVersion uint32
	// ExpireAt 为 nil 表示长期有效。
	ExpireAt  *time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
	CreatedBy string
	UpdatedBy string
}

// Valid 判断密钥在 now 时刻是否有效（未设置过期时间或过期时间晚于 now）。
func (k *AccessKey) Valid(now time.Time) bool { return k.ExpireAt == nil || k.ExpireAt.After(now) }

// AppPatch 是 UpdateApp 写入的字段；nil 表示不修改。SetRateLimit 为 true 时以 RateLimit 整体替换（nil 表示清除）。
type AppPatch struct {
	DisplayName  *string
	Description  *string
	Scopes       *[]string
	IPAllowlist  *[]netip.Prefix
	SetRateLimit bool
	RateLimit    *AppRateLimit
	OwnerUserID  *uuid.UUID
}

// AppRepo 是应用仓储（data 实现）。全部方法必须在该租户的 Transactor 事务内调用。
//
// 锁语义（设计第 5.3 节，全局顺序 tenant_setting → 被引用的 role → iam_user → app / app_access_key）：
// 应用行在被引用的角色与负责人之后加锁；应用行加锁后只做无锁读取。
type AppRepo interface {
	// GetApp 按 ID 读取并按 lock 加行锁；不存在返回 ErrAppNotFound（metadata app_id）。
	GetApp(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*App, error)
	// ListApps 按条件分页列出应用。过滤字段：state（STATE_ACTIVE / STATE_DISABLED）、display_name（支持前缀）；
	// 排序字段：create_time（默认降序）、display_name。scope 为调用方可见性约束：部门类按负责人（未删除用户）的
	// 所属部门，CreatedBy 按 app.created_by；MatchesNothing 时先校验过滤与排序再返回空。
	ListApps(ctx context.Context, tenantID uuid.UUID, q listing.Query, scope OrgScope) ([]*App, error)
	// CountApps 返回与 ListApps 相同条件（不含分页）的总数；filter 为空、scope.All 时即租户应用总数。
	CountApps(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition, scope OrgScope) (int64, error)
	// InsertApp 创建应用（字段由调用方填好：ID、Revision = 1、时间与操作者）；显示名重复返回
	// ErrAppNameDuplicated（metadata display_name）。
	InsertApp(ctx context.Context, a *App) error
	// UpdateApp 按 patch 更新并 revision + 1，返回更新后的应用；调用方须已 LockUpdate 读取并校验 etag。
	// 改名重复返回 ErrAppNameDuplicated；不存在返回 ErrAppNotFound。
	UpdateApp(ctx context.Context, tenantID, id uuid.UUID, patch AppPatch) (*App, error)
	// SetAppState 修改状态并 revision + 1，返回更新后的应用（幂等判定由调用方完成）；不存在返回 ErrAppNotFound。
	SetAppState(ctx context.Context, tenantID, id uuid.UUID, state AppState) (*App, error)
	// DeleteApp 删除应用行（调用方先删除密钥与角色绑定）；不存在返回 ErrAppNotFound。
	DeleteApp(ctx context.Context, tenantID, id uuid.UUID) error
}

// AccessKeyRepo 是访问密钥仓储（data 实现）。全部方法必须在该租户的 Transactor 事务内调用；除 GetAccessKeyByAKID 外
// 读出的密钥不含密文。除 DeleteExpiredAccessKeys 外，写方法的调用方须已对所属应用行 LockUpdate（每应用有效密钥上限
// 依赖该串行）；DeleteExpiredAccessKeys 只删除已失效超过保留期的密钥，不影响有效数，不需要应用行锁（见该方法注释）。
// 更新与删除不涉及 revision（表中没有该列）；更新一律写 updated_at = 当前时间、updated_by = CreatedBy(ctx)。
type AccessKeyRepo interface {
	// GetAccessKey 按应用与 ID 读取并按 lock 加行锁；不存在或不属于该应用返回 ErrAccessKeyNotFound。
	GetAccessKey(ctx context.Context, tenantID, appID, id uuid.UUID, lock LockMode) (*AccessKey, error)
	// GetAccessKeyByAKID 按 AK 字符串读取（含密文，ResolveAccessKey 使用）；不存在返回 ErrAccessKeyNotFound。
	GetAccessKeyByAKID(ctx context.Context, tenantID uuid.UUID, accessKeyID string) (*AccessKey, error)
	// ListAccessKeys 列出应用的密钥（含已过期），按 created_at、id 降序，offset 分页。
	ListAccessKeys(ctx context.Context, tenantID, appID uuid.UUID, page listing.Page) ([]*AccessKey, error)
	// AccessKeyIDsOfApp 返回应用全部密钥的 AK 字符串（升序，app.changed 使用）。
	AccessKeyIDsOfApp(ctx context.Context, tenantID, appID uuid.UUID) ([]string, error)
	// CountValidAccessKeys 返回应用在 now 时刻有效的密钥数。
	CountValidAccessKeys(ctx context.Context, tenantID, appID uuid.UUID, now time.Time) (int, error)
	// InsertAccessKey 写入密钥（全部字段含密文由调用方填好）。
	InsertAccessKey(ctx context.Context, k *AccessKey) error
	// SetAccessKeyExpiry 设置过期时间并更新 updated_at / updated_by，返回更新后的密钥（轮换缩短旧密钥的有效期）；
	// 不存在返回 ErrAccessKeyNotFound。
	SetAccessKeyExpiry(ctx context.Context, tenantID, id uuid.UUID, at time.Time) (*AccessKey, error)
	// DeleteAccessKey 删除应用的一个密钥，返回删除前的值；不存在或不属于该应用返回 ErrAccessKeyNotFound。
	DeleteAccessKey(ctx context.Context, tenantID, appID, id uuid.UUID) (*AccessKey, error)
	// DeleteAppAccessKeys 删除应用的全部密钥，返回被删除的密钥（按 ID 升序）。
	DeleteAppAccessKeys(ctx context.Context, tenantID, appID uuid.UUID) ([]*AccessKey, error)
	// DeleteExpiredAccessKeys 删除租户内过期时间早于 before 的密钥，至多 limit 个，返回删除数（过期清理）。不要求
	// 应用行锁；以 FOR UPDATE SKIP LOCKED 选取，跳过其他事务正锁定的密钥（不等待，避免与强制 DeleteApp 死锁），
	// 被跳过的行下一轮再清理。
	DeleteExpiredAccessKeys(ctx context.Context, tenantID uuid.UUID, before time.Time, limit int) (int, error)
}

// CredentialGenerator 生成访问密钥的凭据（data 以 crypto/rand 实现）。
type CredentialGenerator interface {
	// NewCredentials 生成 AK（FormatAccessKeyID，内嵌租户路由）与 SK（32 字节随机数的 base64url）。
	NewCredentials(tenantID uuid.UUID) (accessKeyID, secret string)
}

// SecretSealer 加密 / 解密访问密钥的 SK（data 以 pkg/crypto.Envelope 实现，AAD 绑定 {租户, app_access_key, secret,
// 密钥行 ID}）。两个方法都可能调用 KMS，必须在业务事务之外调用（PG-43）：写入时行 ID 预先生成、先加密再进入事务；
// 解析时事务内读出密文、提交后再解密。错误信息不含 SK。
type SecretSealer interface {
	// SealSecret 加密 SK，返回密文与所用的 DEK 版本。
	SealSecret(ctx context.Context, tenantID, keyID uuid.UUID, secret string,
	) (cipher []byte, keyVersion uint32, err error)
	// OpenSecret 解密 SK；密文被篡改或 AAD 不符（行 ID、租户不同）返回错误。
	OpenSecret(ctx context.Context, tenantID, keyID uuid.UUID, cipher []byte) ([]byte, error)
}

// AccessKeyMetrics 记录 AK 解析结果（data.Metrics 实现 iot_iam_access_key_resolves_total）。
type AccessKeyMetrics interface {
	// AccessKeyResolved 记录一次解析结果：found / not_found / denied。
	AccessKeyResolved(result string)
}

// AccessKeyCleanupMetrics 记录过期密钥清理（server 装配实现 iot_iam_expired_access_keys_deleted_total）。
type AccessKeyCleanupMetrics interface {
	// ExpiredAccessKeysDeleted 记录一轮清理删除的密钥数。
	ExpiredAccessKeysDeleted(n int)
}
