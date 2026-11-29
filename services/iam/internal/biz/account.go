package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/authz"
)

// 本文件实现 AccountService 的本人用例（设计文档第 9.1 节，T4）：目标恒为调用者本人（accountSelf，代租户主体取 htid）。
// 两个写方法（UpdateAccount、ChangeAccountPassword）在事务外读取与事务内 FOR UPDATE 之后都复核本人有效、当前会话有效
// （纵深防御：apigw 吊销生效前或吊销表丢失期间，已禁用用户或已结束会话的访问令牌仍可能到达 iam）；只读方法与吊销会话
// 不做此复核（不扩大权限）。全部方法在本人已删除时返回 USER_NOT_FOUND。本人改密凭据敏感，放在 AuthUsecase
// （auth_password.go）以共用失败计数。

// AccountDeps 是本人账号用例的依赖。
type AccountDeps struct {
	Tx       Transactor
	Tenants  TenantReader
	Users    UserRepo
	Sessions SessionRepo
	Grants   *SubjectGrants
	Menus    *MenuReader
	Sealer   PIISealer
	// Auth 提供本人会话吊销（与 Logout 共用）。
	Auth    *AuthUsecase
	Auditor Auditor
	Clock   Clock
}

// AccountUsecase 实现 AccountService 的本人用例（改密见 AuthUsecase.ChangeAccountPassword）。可并发使用。
type AccountUsecase struct {
	d AccountDeps
}

// NewAccountUsecase 创建本人账号用例。
func NewAccountUsecase(d AccountDeps) *AccountUsecase {
	return &AccountUsecase{d: d}
}

// AccountView 是本人账号视图。
type AccountView struct {
	// User 为本人（邮箱、手机号为完整值）。
	User *UserView
	// Tenant 为本人所属租户（代租户主体为平台租户）。
	Tenant *Tenant
	// Grant 为授权快照（角色编码、权限并集、数据范围与访问令牌一致）。
	Grant SubjectGrant
	// Menus 为按权限过滤后的可见菜单节点。
	Menus []Menu
}

// AccountUpdate 是 UpdateAccount 的输入：字段为 nil 表示不修改。
type AccountUpdate struct {
	DisplayName *string
	// Email、Phone 指向空串表示清除。
	Email *string
	Phone *string
	// ExpectedRevision 为期望的 revision（etag）；0 表示不校验。
	ExpectedRevision int64
}

// Get 返回本人账号：只读快照内读取用户与授权快照；事务外读取租户、可见菜单并解密 PII。
func (uc *AccountUsecase) Get(ctx context.Context) (*AccountView, error) {
	tid, uid, _, err := accountSelf(ctx)
	if err != nil {
		return nil, err
	}
	t, err := uc.d.Tenants.GetTenant(ctx, tid)
	if err != nil {
		return nil, err
	}
	var (
		u     *User
		grant SubjectGrant
	)
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		var err error
		if u, err = uc.d.Users.GetUser(ctx, tid, uid, LockNone); err != nil {
			return err
		}
		grant, err = uc.d.Grants.ForUser(ctx, u, t.IsPlatform)
		return err
	})
	if err != nil {
		return nil, err
	}
	return uc.present(ctx, t, u, grant)
}

// Update 修改本人的显示名、邮箱与手机号。修改邮箱 / 手机号按 UserPatch.PII 的乐观重试协议执行（事务外读取、解密、合并、
// 加密；锁内 revision 变化则重试，用尽返回 CONFLICT）。事务内先复核本人与当前会话、再校验 etag，最后判定有无变化：
// 无变化为幂等返回（不写、不审计），有变化写入（revision + 1）并审计 user.updated（审计值不含 PII）。
func (uc *AccountUsecase) Update(ctx context.Context, in AccountUpdate) (*AccountView, error) {
	tid, uid, sid, err := accountSelf(ctx)
	if err != nil {
		return nil, err
	}
	if in.Email != nil {
		v := normalizeEmail(*in.Email)
		in.Email = &v
	}
	if in.Phone != nil {
		v := strings.TrimSpace(*in.Phone)
		in.Phone = &v
	}
	t, err := uc.d.Tenants.GetTenant(ctx, tid)
	if err != nil {
		return nil, err
	}
	for attempt := 1; ; attempt++ {
		pc, err := uc.preparePII(ctx, tid, uid, sid, in)
		if err != nil {
			return nil, err
		}
		u, grant, err := uc.updateTx(ctx, t, uid, sid, in, pc)
		if errors.Is(err, errUserStale) {
			if attempt < maxUserUpdateAttempts {
				continue
			}
			return nil, ErrConflict
		}
		if err != nil {
			return nil, err
		}
		return uc.present(ctx, t, u, grant)
	}
}

// preparePII 在事务外读取本人（复核本人与当前会话）、解密原值、合并修改并整体加密；不修改 PII 时返回 nil。
func (uc *AccountUsecase) preparePII(ctx context.Context, tid, uid, sid uuid.UUID, in AccountUpdate,
) (*piiChange, error) {
	if in.Email == nil && in.Phone == nil {
		return nil, nil //nolint:nilnil // 不修改 PII
	}
	var u *User
	err := uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		var err error
		if u, err = uc.d.Users.GetUser(ctx, tid, uid, LockNone); err != nil {
			return err
		}
		return accountCheckSelf(ctx, uc.d.Sessions, u, sid, uc.d.Clock.Now())
	})
	if err != nil {
		return nil, err
	}
	cur, err := uc.d.Sealer.Open(ctx, tid, uid, u.PII)
	if err != nil {
		return nil, fmt.Errorf("解密用户的个人信息: %w", err)
	}
	next := cur
	pc := &piiChange{base: u.Revision}
	if in.Email != nil && *in.Email != cur.Email {
		next.Email = *in.Email
		pc.fields = append(pc.fields, "email")
	}
	if in.Phone != nil && *in.Phone != cur.Phone {
		next.Phone = *in.Phone
		pc.fields = append(pc.fields, "phone")
	}
	if len(pc.fields) == 0 {
		return pc, nil
	}
	sealed, err := uc.d.Sealer.Seal(ctx, tid, uid, next)
	if err != nil {
		return nil, fmt.Errorf("加密用户的个人信息: %w", err)
	}
	pc.sealed = &sealed
	return pc, nil
}

// updateTx 是 Update 的事务部分（锁顺序 iam_user → session）：FOR UPDATE 读取本人 → 复核本人与当前会话 → PII 合并后
// 被修改则 errUserStale → etag → 有变化时写入并审计。返回事务结束时的用户与授权快照。
func (uc *AccountUsecase) updateTx(ctx context.Context, t *Tenant, uid, sid uuid.UUID, in AccountUpdate,
	pc *piiChange,
) (*User, SubjectGrant, error) {
	var (
		out   *User
		grant SubjectGrant
	)
	err := uc.d.Tx.InTx(ctx, t.ID, func(ctx context.Context) error {
		now := uc.d.Clock.Now()
		u, err := uc.d.Users.GetUser(ctx, t.ID, uid, LockUpdate)
		if err != nil {
			return err
		}
		if err := accountCheckSelf(ctx, uc.d.Sessions, u, sid, now); err != nil {
			return err
		}
		if pc != nil && u.Revision != pc.base {
			return errUserStale
		}
		if err := requireRevision(u, in.ExpectedRevision); err != nil {
			return err
		}
		if grant, err = uc.d.Grants.ForUser(ctx, u, t.IsPlatform); err != nil {
			return err
		}
		patch, changed := accountPatch(u, in, pc)
		if len(changed) == 0 {
			out = u
			return nil
		}
		if out, err = uc.d.Users.UpdateUser(ctx, t.ID, uid, patch); err != nil {
			return err
		}
		return uc.d.Auditor.Record(ctx, userAudit(t.ID, uid, "updated", authUserView(u, grant.Roles, now),
			authUserView(out, grant.Roles, now), changed, nil))
	})
	return out, grant, err
}

// accountPatch 计算实际变化的字段（与当前值相同的字段被忽略），返回修改与升序的字段名。
func accountPatch(u *User, in AccountUpdate, pc *piiChange) (UserPatch, []string) {
	var (
		patch   UserPatch
		changed []string
	)
	if in.DisplayName != nil && *in.DisplayName != u.DisplayName {
		patch.DisplayName = in.DisplayName
		changed = append(changed, "display_name")
	}
	if pc != nil && pc.sealed != nil {
		patch.PII = pc.sealed
		changed = append(changed, pc.fields...)
	}
	slices.Sort(changed)
	return patch, changed
}

// ListSessions 返回本人未过期的有效会话（最多 AuthMaxAccountSessions 个，按创建时间倒序）、当前会话 ID 与本人的用户 ID。
// 当前会话 ID 只在调用者的会话出现在返回列表中时给出，否则（主体没有会话、会话已结束或不在前 AuthMaxAccountSessions 个中）
// 为 uuid.Nil。本人已删除返回 USER_NOT_FOUND。
func (uc *AccountUsecase) ListSessions(ctx context.Context) ([]*Session, uuid.UUID, uuid.UUID, error) {
	tid, uid, sid, err := accountSelf(ctx)
	if err != nil {
		return nil, uuid.Nil, uuid.Nil, err
	}
	var sessions []*Session
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		if _, err := uc.d.Users.GetUser(ctx, tid, uid, LockNone); err != nil {
			return err
		}
		var err error
		sessions, err = uc.d.Sessions.ListUserSessions(ctx, tid, uid, uc.d.Clock.Now(), AuthMaxAccountSessions)
		return err
	})
	if err != nil {
		return nil, uuid.Nil, uuid.Nil, err
	}
	if !slices.ContainsFunc(sessions, func(s *Session) bool { return s.ID == sid }) {
		sid = uuid.Nil
	}
	return sessions, sid, uid, nil
}

// RevokeSession 吊销本人的会话（原因 logout；吊销当前会话即注销）：本人已删除返回 USER_NOT_FOUND；资源名中的用户不是本人、
// 会话不存在或不属于本人返回 USER_SESSION_NOT_FOUND（metadata session_id）；已结束的会话幂等成功（不审计）。
func (uc *AccountUsecase) RevokeSession(ctx context.Context, userID, sessionID uuid.UUID) error {
	tid, uid, _, err := accountSelf(ctx)
	if err != nil {
		return err
	}
	if userID != uid {
		return ErrSessionNotFound.WithMetadata("session_id", sessionID.String())
	}
	// 先确认本人存在：revokeOwnSession 的幂等分支不读用户（它与 Logout 共用，注销不因用户已删除而失败）。
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		_, err := uc.d.Users.GetUser(ctx, tid, uid, LockNone)
		return err
	})
	if err != nil {
		return err
	}
	return uc.d.Auth.revokeOwnSession(ctx, tid, uid, sessionID)
}

// present 在事务之外生成账号视图：解密 PII（完整值，只对本人可见）、按权限过滤租户可见的菜单。
func (uc *AccountUsecase) present(ctx context.Context, t *Tenant, u *User, grant SubjectGrant,
) (*AccountView, error) {
	pii, err := uc.d.Sealer.Open(ctx, t.ID, u.ID, u.PII)
	if err != nil {
		return nil, fmt.Errorf("解密用户的个人信息: %w", err)
	}
	menus, err := uc.d.Menus.ListMenus(ctx, t.ID)
	if err != nil {
		return nil, err
	}
	menus, err = accountMenus(menus, grant)
	if err != nil {
		return nil, err
	}
	v := authUserView(u, grant.Roles, uc.d.Clock.Now())
	v.Email, v.Phone = pii.Email, pii.Phone
	return &AccountView{User: v, Tenant: t, Grant: grant, Menus: menus}, nil
}

// accountMenus 按授权快照过滤菜单（menus 须按层级升序）：节点可见要求其上级节点可见（结果是一棵完整的树，不含孤立
// 节点）；有权限码的节点还要求权限并集授予该权限码（平台超级管理员全部可见）；目录节点只在有可见子节点时保留。保持输入顺序。
func accountMenus(menus []Menu, grant SubjectGrant) ([]Menu, error) {
	set, err := authz.NewSet(grant.Permissions...)
	if err != nil {
		return nil, fmt.Errorf("编译本人的权限: %w", err)
	}
	// 由浅到深：上级不可见或未授予权限码的节点不可见（例如只授予按钮、未授予其页面时，按钮不可见）。
	reachable := make(map[string]bool, len(menus))
	for i := range menus {
		m := &menus[i]
		ok := m.Parent == "" || reachable[m.Parent]
		if m.Kind != MenuDirectory {
			ok = ok && (grant.PlatformAdmin || set.AllowsCode(m.Permission))
		}
		reachable[m.Code] = ok
	}
	// 由深到浅：子节点先于其目录确定是否保留，目录只在有保留的子节点时保留。
	keep := make([]bool, len(menus))
	hasChild := make(map[string]bool, len(menus))
	for i := len(menus) - 1; i >= 0; i-- {
		m := &menus[i]
		keep[i] = reachable[m.Code] && (m.Kind != MenuDirectory || hasChild[m.Code])
		if keep[i] && m.Parent != "" {
			hasChild[m.Parent] = true
		}
	}
	out := make([]Menu, 0, len(menus))
	for i := range menus {
		if keep[i] {
			out = append(out, menus[i])
		}
	}
	return out, nil
}

// accountCheckSelf 复核本人有效与当前会话有效（两个写方法的纵深防御，须在本人租户的事务内调用；会话读取在 iam_user 之后）：
// 用户非 active 返回 USER_DISABLED；主体没有会话、会话不存在、不属于本人或已结束（含已过期）返回 USER_SESSION_NOT_FOUND。
func accountCheckSelf(ctx context.Context, sessions SessionRepo, u *User, sid uuid.UUID, now time.Time) error {
	if !u.Active() {
		return ErrUserDisabled
	}
	if sid == uuid.Nil {
		return ErrSessionNotFound
	}
	s, err := sessions.GetSession(ctx, u.TenantID, sid, LockNone)
	switch {
	case errors.Is(err, ErrSessionNotFound):
		return ErrSessionNotFound.WithMetadata("session_id", sid.String())
	case err != nil:
		return err
	case s.UserID != u.ID || s.EffectiveState(now) != SessionActive:
		return ErrSessionNotFound.WithMetadata("session_id", sid.String())
	}
	return nil
}
