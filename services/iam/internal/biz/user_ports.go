package biz

import (
	"context"
	"net/netip"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义用户的领域模型、仓储端口、PII 加密端口与口令哈希端口（设计文档第 7.2、8.2、8.3、14 节，T2）。

// UserState 是用户状态（iam_user.state）；锁定是叠加在 active 上的临时状态（LockedUntil）。
type UserState string

// 用户状态。
const (
	UserActive   UserState = "active"
	UserDisabled UserState = "disabled"
)

// SealedPII 是用户 PII 的持久化形式：邮箱 / 手机号的信封加密密文与 HMAC 盲索引（iam_user 的 *_cipher、*_hmac、
// pii_key_version 列）。字段为 nil 表示未设置；用户删除时全部清空。
type SealedPII struct {
	EmailCipher []byte
	PhoneCipher []byte
	EmailHMAC   []byte
	PhoneHMAC   []byte
	// KeyVersion 为加密所用的 DEK 版本；没有任何密文时为 0（列为 NULL）。
	KeyVersion uint32
}

// Empty 判断是否没有任何 PII。
func (s SealedPII) Empty() bool { return s.EmailCipher == nil && s.PhoneCipher == nil }

// UserPII 是用户 PII 的明文（已规范化：邮箱小写、去首尾空白；手机号为 E.164）；空串表示未设置。
type UserPII struct {
	Email string
	Phone string
}

// User 是用户（iam_user 表的领域表示，只含未删除或刚被软删除的行）。
type User struct {
	ID       uuid.UUID
	TenantID uuid.UUID
	// Username 为登录名（小写），租户内未删除用户唯一，创建后不可修改。
	Username    string
	DisplayName string
	PII         SealedPII
	// DepartmentID 为所属部门；uuid.Nil 表示未分配（部门类数据范围对其不生效）。
	DepartmentID uuid.UUID
	State        UserState
	// PasswordHash 为 argon2id PHC 字符串。
	PasswordHash      string
	PasswordUpdatedAt time.Time
	// PasswordChangeRequired 为 true 时下次登录必须先改密（新建、管理员重置后）。
	PasswordChangeRequired bool
	// PasswordHistory 为最近的口令哈希（新在前，≤ MaxPasswordHistory，含当前口令），用于禁止复用。
	PasswordHistory []string
	// LockedUntil 为库内锁定到期时间；nil 或早于当前时间表示未锁定（认证流程维护，不递增 Revision）。
	LockedUntil *time.Time
	// FailedLoginCount 与 FailedWindowStart 为库内兜底失败计数（认证流程维护）。
	FailedLoginCount  int
	FailedWindowStart *time.Time
	// AuthzVersion 为用户授权版本（令牌 uv），只经 Versions.BumpUser 递增。
	AuthzVersion int64
	LastLoginAt  *time.Time
	// LastLoginIP 为最近一次登录成功的客户端 IP；无效值表示从未登录或来源不可信。
	LastLoginIP netip.Addr
	// Revision 为乐观锁版本（etag），管理员可见属性变化时加 1。
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
	CreatedBy string
	UpdatedBy string
	// DeletedAt 非 nil 表示已软删除（仓储的读取方法不返回已删除用户，只有 SoftDeleteUser 的返回值带它）。
	DeletedAt *time.Time
}

// Clone 返回深拷贝（审计的前后值需要独立对象）。
func (u *User) Clone() *User {
	c := *u
	c.PII = SealedPII{
		EmailCipher: slices.Clone(u.PII.EmailCipher), PhoneCipher: slices.Clone(u.PII.PhoneCipher),
		EmailHMAC: slices.Clone(u.PII.EmailHMAC), PhoneHMAC: slices.Clone(u.PII.PhoneHMAC),
		KeyVersion: u.PII.KeyVersion,
	}
	c.PasswordHistory = slices.Clone(u.PasswordHistory)
	return &c
}

// Active 判断用户是否为正常状态（不考虑锁定）。
func (u *User) Active() bool { return u.State == UserActive }

// Locked 判断用户在 now 时刻是否处于库内锁定期。
func (u *User) Locked(now time.Time) bool { return u.LockedUntil != nil && u.LockedUntil.After(now) }

// UserPatch 是 UpdateUser 可修改的字段；nil 表示不修改。
type UserPatch struct {
	DisplayName *string
	// PII 非 nil 时整体替换 PII 列（由 PIISealer.Seal 在事务外生成）。只改邮箱或手机号之一时，调用方在事务外
	// 读取用户（记下 Revision）、Open 原值、合并后整体 Seal；进入事务后 LockUpdate 读取，若 Revision 与事务外读取时
	// 不同（不论客户端是否带 etag），说明 PII 可能已被并发修改，须放弃本次结果、重新执行事务外的读取与合并
	// （有限次重试，仍冲突返回 ErrConflict），防止整体覆盖抹掉另一方的修改。
	PII *SealedPII
	// DepartmentID 指向 uuid.Nil 表示移出部门。
	DepartmentID *uuid.UUID
}

// PasswordChange 是写入新口令的列值（由 Passwords.Prepare 生成）。
type PasswordChange struct {
	// Hash 为新口令的 argon2id 哈希。
	Hash string
	// History 为更新后的口令历史（新在前，含 Hash）。
	History []string
	// ChangeRequired 为下次登录是否必须改密（管理员重置为 true，本人改密为 false）。
	ChangeRequired bool
}

// UserRepo 是用户仓储（data 实现）。全部方法必须在该租户的 Transactor 事务内调用；读取方法只返回未删除的用户，
// 不存在（含已删除）返回 ErrUserNotFound（metadata user_id）。
//
// 锁语义（设计第 5.3 节，全局顺序 tenant_setting → role / department → iam_user → session → app）：
//   - DisableUser、DeleteUser、AssignUserRoles 先 Versions.LockTenant（会改变有效系统管理员集合，租户级串行）；
//   - 被引用或被修改的角色 / 部门行在 iam_user 之前锁定：分配的角色、调入的部门 LockKeyShare；DeleteUser 的
//     DepartmentRepo.ClearLeader 也在此阶段执行（对 iam_user 取任何行锁之前）；
//   - 然后对目标用户 LockUpdate 读取并校验 etag（可先不加锁读取做前置判定，锁内复核 Revision），更新 iam_user，
//     最后（吊销类）经 Versions.RevokeUserSessions 更新 session；
//   - 引用另一个用户（部门负责人、应用负责人）时用 LockShare 确认其未删除：用户为软删除，FOR KEY SHARE 不阻塞
//     软删除的 UPDATE；设置部门负责人的事务另须先持有租户级锁（见 DepartmentRepo）。
type UserRepo interface {
	// GetUser 按 ID 读取未删除的用户并按 lock 加行锁。
	GetUser(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*User, error)
	// GetUserByUsername 按登录名（小写）读取未删除的用户并按 lock 加行锁（登录、ChangeExpiredPassword 使用）。
	GetUserByUsername(ctx context.Context, tenantID uuid.UUID, username string, lock LockMode) (*User, error)
	// GetUsers 批量读取未删除的用户（不加锁，BatchGetUsers）；结果按 ID 升序，不存在的 ID 被省略。
	GetUsers(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID) ([]*User, error)
	// ListUsers 按条件分页列出未删除的用户。过滤字段：state（active / disabled）、department（部门 ID 字符串）、
	// username（支持前缀）、display_name（前缀）；排序字段：create_time（默认降序）、username。scope 为调用方可见性约束。
	ListUsers(ctx context.Context, tenantID uuid.UUID, q listing.Query, scope OrgScope) ([]*User, error)
	// CountUsers 返回与 ListUsers 相同条件（不含分页）的总数。
	CountUsers(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition, scope OrgScope) (int64, error)
	// InsertUsers 批量创建用户（一条多值 INSERT，CreateUser 传一个）：字段由调用方填好（ID、Revision = 1、
	// AuthzVersion = 1、口令与历史、PII、时间与操作者）。登录名重复返回 ErrUsernameDuplicated（metadata username；
	// 批量内部重复由调用方先行判定）。
	InsertUsers(ctx context.Context, users []*User) error
	// UpdateUser 按 patch 更新并 revision + 1，返回更新后的用户；调用方须已 LockUpdate 读取并校验 etag。
	UpdateUser(ctx context.Context, tenantID, id uuid.UUID, patch UserPatch) (*User, error)
	// SetUserState 修改用户状态并 revision + 1，返回更新后的用户（DisableUser / EnableUser；幂等判定由调用方完成）。
	SetUserState(ctx context.Context, tenantID, id uuid.UUID, state UserState) (*User, error)
	// SetPassword 写入新口令（password_hash、password_history、password_updated_at = 当前时间、
	// is_password_change_required）并 revision + 1，返回更新后的用户。
	SetPassword(ctx context.Context, tenantID, id uuid.UUID, change PasswordChange) (*User, error)
	// ClearLockout 清零库内锁定与失败计数（locked_until、failed_login_count、failed_window_start），不递增 revision
	// （这些列由认证流程维护），返回更新后的用户。UnlockUser 与 iam user unlock 使用（Valkey 侧由 LoginStateStore.Unlock 清除）。
	ClearLockout(ctx context.Context, tenantID, id uuid.UUID) (*User, error)
	// SoftDeleteUser 软删除用户：设置 deleted_at，清空 department_id、全部 PII 列与 pii_key_version，revision + 1，
	// 返回删除后的用户（DeletedAt 非 nil）。角色绑定、负责人引用、会话与应用由调用方经各自端口处理。
	SoftDeleteUser(ctx context.Context, tenantID, id uuid.UUID) (*User, error)
	// CountActiveUsersWithTemplate 返回绑定引用模板 template 的内置角色、state = active 且未删除的用户数（去重）。
	// 「最后一个系统管理员」判定（template = TemplateTenantAdmin）必须在 LockTenant 之后调用，避免写偏斜。
	CountActiveUsersWithTemplate(ctx context.Context, tenantID uuid.UUID, template string) (int64, error)
}

// PIISealer 加密 / 解密用户 PII 并计算盲索引（data 以 pkg/crypto.Envelope 与 pii.hmac_key 实现，设计第 8.3、14 节）。
// 信封加密的 AAD 绑定 {tenant_id, iam_user, 列名（email / phone）, 用户 ID}；盲索引为
// HMAC-SHA256(pii.hmac_key, 用途标签 ‖ 租户 ID ‖ 列名 ‖ 值)，同租户同列同值相同、跨租户不同。
//
// Seal 与 Open 都可能调用 KMS（Seal 首次为租户生成 DEK，Open 在 DEK 缓存未命中时解包），都必须在业务事务之外调用
// （PG-43）：写入时行 ID 预先生成、先 Seal 再进入 InTx 写行；读取（GetUser / ListUsers 的掩码返回、UpdateUser 的
// 合并）先在事务内读出密文、提交后再 Open。
type PIISealer interface {
	// Seal 加密全部 PII 字段（空串字段输出 nil），KeyVersion 为本次使用的 DEK 版本（全部为空时为 0）。
	// 部分修改时调用方先 Open 原值、合并后整体 Seal，保证两列使用同一 DEK 版本（并发保护见 UserPatch.PII）。
	Seal(ctx context.Context, tenantID, userID uuid.UUID, pii UserPII) (SealedPII, error)
	// Open 解密 PII（nil 密文得到空串）；密文被篡改或 AAD 不符返回错误。
	Open(ctx context.Context, tenantID, userID uuid.UUID, sealed SealedPII) (UserPII, error)
}

// PasswordHasher 计算与校验口令哈希（data 以 pkg/crypto.PasswordHasher 实现 argon2id，并以 password.max_concurrency
// 信号量限制并发：排队超过 password.queue_timeout（默认 2 秒）返回 ErrUnavailable，防止内存耗尽）。
type PasswordHasher interface {
	// Hash 计算口令的 argon2id 哈希（PHC 字符串，每次新盐）。
	Hash(ctx context.Context, password string) (string, error)
	// Verify 以常量时间校验口令；不匹配返回 (false, nil)，哈希格式非法返回错误。
	Verify(ctx context.Context, password, encoded string) (bool, error)
	// NeedsRehash 判断哈希是否需要按当前参数重新计算（登录成功后升级）。
	NeedsRehash(encoded string) bool
}

// WeakPasswordChecker 判断口令是否命中内嵌的常见弱口令表（data/weakpw，按小写比较，设计第 14 节 ASVS 2.1.7）。
type WeakPasswordChecker interface {
	IsWeak(password string) bool
}

// UserMetrics 记录用户用例的指标（server 装配实现，标签有界）。
type UserMetrics interface {
	// LoginStateCleanupFailed 记录删除用户提交后清除 Valkey 登录状态（lf / lk 键）失败。
	LoginStateCleanupFailed()
}
