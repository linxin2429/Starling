package biz

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件实现用户用例的公共部分与读取（设计文档第 7.2、8.2、9.4 节，T2）。
//
// 每个用例先由 CallerResolver 构造调用方，再在该租户的事务内按第 5.3 节的全局锁顺序执行
// （tenant_setting → 被引用的 role / department → iam_user → session → app）。PII 的加解密与口令哈希都在
// 业务事务之外完成（PG-43）：写入时行 ID 预先生成、先 Seal 再进入事务；读取时事务内读出密文、提交后再 Open。
// 按 ID 访问不可见的用户统一返回 USER_NOT_FOUND（BOLA）；邮箱 / 手机号一律以掩码返回（完整值只对本人可见，
// 由 AccountService 提供）。

const (
	// MaxBatchUsers 是 BatchGetUsers / BatchCreateUsers 单次的用户数上限（与 proto 一致）。
	MaxBatchUsers = 100
	// maxUserUpdateAttempts 是 UpdateUser 乐观重试的次数上限（部分修改 PII 见 UserPatch.PII；部门被并发改动）。
	maxUserUpdateAttempts = 3

	// auditEntityUser 是用户审计的实体（subject audit.iam.user.<action>）。
	auditEntityUser = "user"
	// UserResourceType 是用户的资源类型。
	UserResourceType = "iam.iot/User"
)

// usernamePattern 是登录名格式（与 proto 校验、iam_user 的 CHECK 约束一致）。
var usernamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.@-]{1,63}$`)

// UserView 是用例返回的用户：仓储中的用户、当前角色与掩码后的邮箱 / 手机号。也作为用户审计的前后值
// （审计值不含邮箱 / 手机号：明文只在事务外可得，PII 的修改由审计的 changed_fields 体现）。
type UserView struct {
	User *User
	// RoleIDs 为当前绑定的角色（升序）。
	RoleIDs []uuid.UUID
	// PlatformAdmin 为是否绑定平台超级管理员角色。
	PlatformAdmin bool
	// Locked 为读取时是否处于库内锁定期。
	Locked bool
	// Email 与 Phone 为掩码后的值（MaskPII）；空串表示未设置（审计值中恒为空）。
	Email string
	Phone string
}

// UserList 是 ListUsers 的结果。
type UserList struct {
	// Users 为本次读取的用户（可能比页大小多 1 条，由 service 截断；多出的行不含 PII）。
	Users []*UserView
	// Total 为满足过滤条件与可见性约束的总数。
	Total int64
}

// UserDeps 是用户用例的依赖。
type UserDeps struct {
	Tx          Transactor
	Callers     *CallerResolver
	Grants      *GrantChecker
	Users       UserRepo
	Roles       RoleRepo
	Departments DepartmentRepo
	Versions    *Versions
	Events      EventPublisher
	Auditor     Auditor
	Policies    PolicyReader
	Bounds      PolicyBounds
	Passwords   *Passwords
	Sealer      PIISealer
	LoginState  LoginStateStore
	// Metrics 可为 nil（不记录）。
	Metrics UserMetrics
	Clock   Clock
	IDs     IDGenerator
}

// UserUsecase 实现 UserService 的全部用例，以及不经调用方判定的运维解锁（UnlockByUsername）。可并发使用。
type UserUsecase struct {
	d UserDeps
}

// NewUserUsecase 创建用户用例。
func NewUserUsecase(d UserDeps) *UserUsecase {
	if d.Metrics == nil {
		d.Metrics = noopUserMetrics{}
	}
	return &UserUsecase{d: d}
}

type noopUserMetrics struct{}

func (noopUserMetrics) LoginStateCleanupFailed() {}

// userRow 是事务内读出的用户及其角色（PII 仍为密文，提交后再解密）。
type userRow struct {
	user    *User
	roleIDs []uuid.UUID
	padm    bool
}

// rowFromRoles 由用户与其角色构造 userRow。
func rowFromRoles(u *User, roles []*Role) userRow {
	ids := make([]uuid.UUID, 0, len(roles))
	for _, r := range roles {
		ids = append(ids, r.ID)
	}
	return userRow{user: u, roleIDs: sortedUnique(ids), padm: HasTemplate(roles, TemplatePlatformSuperAdmin)}
}

// view 返回不含 PII 的表示（审计值；对外返回前由 present 补上掩码后的 PII）。
func (uc *UserUsecase) view(r userRow) *UserView {
	return &UserView{
		User: r.user, RoleIDs: slices.Clone(r.roleIDs), PlatformAdmin: r.padm, Locked: r.user.Locked(uc.d.Clock.Now()),
	}
}

// present 在事务之外解密 PII 并生成对外表示（邮箱 / 手机号掩码）。没有密文的用户不调用 KMS。
func (uc *UserUsecase) present(ctx context.Context, rows []userRow) ([]*UserView, error) {
	out := make([]*UserView, 0, len(rows))
	for _, r := range rows {
		pii, err := uc.d.Sealer.Open(ctx, r.user.TenantID, r.user.ID, r.user.PII)
		if err != nil {
			return nil, fmt.Errorf("解密用户 %s 的个人信息: %w", r.user.ID, err)
		}
		out = append(out, uc.masked(r, pii))
	}
	return out, nil
}

// masked 返回带掩码 PII 的对外表示（pii 为明文）。
func (uc *UserUsecase) masked(r userRow, pii UserPII) *UserView {
	v := uc.view(r)
	v.Email, v.Phone = MaskPII(pii.Email), MaskPII(pii.Phone)
	return v
}

// MaskPII 对邮箱 / 手机号做部分掩码，规则与 pkg/audit.MaskPII 一致（审计与接口返回的掩码相同）：
// 邮箱保留本地部分的首字符与域名（alice@example.com → a***@example.com）；其他值按长度保留首尾少量字符
// （≥ 11 保留前 3 后 4，7～10 保留前 2 后 2，3～6 保留首尾各 1，≤ 2 全部掩码）。空串返回空串。
func MaskPII(s string) string {
	if s == "" {
		return ""
	}
	if local, domain, ok := strings.Cut(s, "@"); ok && local != "" && domain != "" {
		r, _ := utf8.DecodeRuneInString(local)
		return string(r) + "***@" + domain
	}
	runes := []rune(s)
	n := len(runes)
	switch {
	case n <= 2:
		return strings.Repeat("*", n)
	case n < 7:
		return string(runes[0]) + strings.Repeat("*", n-2) + string(runes[n-1])
	case n < 11:
		return string(runes[:2]) + strings.Repeat("*", n-4) + string(runes[n-2:])
	default:
		return string(runes[:3]) + strings.Repeat("*", n-7) + string(runes[n-4:])
	}
}

// requireVisible 判定用户对调用方可见；不可见返回 ErrUserNotFound（BOLA）。须在该租户的事务内调用。
func requireVisible(ctx context.Context, c *Caller, u *User) error {
	ok, err := c.SeesUser(ctx, u)
	if err != nil {
		return err
	}
	if !ok {
		return ErrUserNotFound.WithMetadata("user_id", u.ID.String())
	}
	return nil
}

// requireRevision 校验用户的 etag：expected 为 0 表示不校验，不匹配返回 ErrConflict。
func requireRevision(u *User, expected int64) error { return checkRevision(expected, u.Revision) }

// Get 读取单个用户（GetUser）：不可见返回 USER_NOT_FOUND。用户与角色读自同一快照（revision 与角色一致）。
func (uc *UserUsecase) Get(ctx context.Context, id uuid.UUID) (*UserView, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var row userRow
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		u, err := uc.d.Users.GetUser(ctx, tid, id, LockNone)
		if err != nil {
			return err
		}
		if err := requireVisible(ctx, c, u); err != nil {
			return err
		}
		roles, err := uc.d.Roles.SubjectRoles(ctx, tid, SubjectUser, id)
		if err != nil {
			return err
		}
		row = rowFromRoles(u, roles)
		return nil
	})
	if err != nil {
		return nil, err
	}
	views, err := uc.present(ctx, []userRow{row})
	if err != nil {
		return nil, err
	}
	return views[0], nil
}

// List 按调用方的数据范围分页列出用户（ListUsers）；q.Page 由 service 解析（多取 1 条判断下一页）。
// 只为前 size 条（页大小）解密 PII：多取的行只用于判断下一页、由 service 截断，不调用 KMS。
// 本页、总数与角色读自同一快照。
func (uc *UserUsecase) List(ctx context.Context, q listing.Query, size int) (*UserList, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var (
		rows  []userRow
		total int64
	)
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		scope := c.OrgScope()
		users, err := uc.d.Users.ListUsers(ctx, tid, q, scope)
		if err != nil {
			return err
		}
		if total, err = uc.d.Users.CountUsers(ctx, tid, q.Filter, scope); err != nil {
			return err
		}
		rows, err = uc.withRoles(ctx, tid, users)
		return err
	})
	if err != nil {
		return nil, err
	}
	size = max(min(size, len(rows)), 0)
	views, err := uc.present(ctx, rows[:size])
	if err != nil {
		return nil, err
	}
	for _, r := range rows[size:] {
		views = append(views, uc.view(r))
	}
	return &UserList{Users: views, Total: total}, nil
}

// BatchGet 批量读取用户（BatchGetUsers）：不存在或不可见的用户被省略，结果按请求顺序排列（重复的 ID 只返回一次）。
func (uc *UserUsecase) BatchGet(ctx context.Context, ids []uuid.UUID) ([]*UserView, error) {
	if len(ids) == 0 || len(ids) > MaxBatchUsers {
		return nil, InvalidField("names", fmt.Sprintf("须为 1～%d 个", MaxBatchUsers))
	}
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var rows []userRow
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		users, err := uc.d.Users.GetUsers(ctx, tid, sortedUnique(ids))
		if err != nil {
			return err
		}
		visible := make([]*User, 0, len(users))
		for _, u := range users {
			ok, err := c.SeesUser(ctx, u)
			if err != nil {
				return err
			}
			if ok {
				visible = append(visible, u)
			}
		}
		rows, err = uc.withRoles(ctx, tid, visible)
		return err
	})
	if err != nil {
		return nil, err
	}
	views, err := uc.present(ctx, rows)
	if err != nil {
		return nil, err
	}
	byID := make(map[uuid.UUID]*UserView, len(views))
	for _, v := range views {
		byID[v.User.ID] = v
	}
	out := make([]*UserView, 0, len(views))
	for _, id := range ids {
		if v, ok := byID[id]; ok {
			out = append(out, v)
			delete(byID, id)
		}
	}
	return out, nil
}

// withRoles 批量补全用户的角色（一条查询）与平台超级管理员标记（只有平台租户可能有 padm，只在平台租户读取该角色）。
func (uc *UserUsecase) withRoles(ctx context.Context, tid uuid.UUID, users []*User) ([]userRow, error) {
	if len(users) == 0 {
		return nil, nil
	}
	ids := make([]uuid.UUID, len(users))
	for i, u := range users {
		ids[i] = u.ID
	}
	bindings, err := uc.d.Roles.SubjectRoleIDs(ctx, tid, SubjectUser, ids)
	if err != nil {
		return nil, err
	}
	var padmRole uuid.UUID
	if tid == PlatformTenantID {
		roles, err := uc.d.Roles.GetRolesByCodes(ctx, tid, []string{TemplatePlatformSuperAdmin})
		if err != nil {
			return nil, err
		}
		for _, r := range roles {
			if r.TemplateCode == TemplatePlatformSuperAdmin {
				padmRole = r.ID
			}
		}
	}
	rows := make([]userRow, len(users))
	for i, u := range users {
		roleIDs := bindings[u.ID]
		rows[i] = userRow{
			user: u, roleIDs: sortedUnique(roleIDs),
			padm: padmRole != uuid.Nil && slices.Contains(roleIDs, padmRole),
		}
	}
	return rows, nil
}

// userAudit 构造一条用户审计；before / after 为 nil 表示无前值 / 后值。
func userAudit(tid, id uuid.UUID, action string, before, after *UserView, changed []string,
	actor *Actor,
) AuditEntry {
	e := AuditEntry{
		TenantID: tid, Entity: auditEntityUser, Action: action, ResourceType: UserResourceType,
		ResourceName: "users/" + id.String(), ChangedFields: changed, Actor: actor,
	}
	if before != nil {
		e.Old = before
	}
	if after != nil {
		e.New = after
	}
	return e
}

// ownedAppAudits 返回负责人联动禁用的每个应用的审计（级联变更每个资源一条，ADR-0028）。
func ownedAppAudits(tid uuid.UUID, apps []OwnedApp) []AuditEntry {
	out := make([]AuditEntry, 0, len(apps))
	for _, a := range apps {
		e := AuditEntry{
			TenantID: tid, Entity: auditEntityApp, Action: "disabled", ResourceType: AppResourceType,
			ResourceName: "apps/" + a.AppID.String(), ChangedFields: []string{"state"},
		}
		// 只赋非 nil 的前后值：类型化的 nil 指针会被当作有值交给编码器。
		if a.Before != nil {
			e.Old = a.Before
		}
		if a.After != nil {
			e.New = a.After
		}
		out = append(out, e)
	}
	return out
}
