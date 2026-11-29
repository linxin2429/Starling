package biz

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
)

// 本文件实现本人改密（AccountService.ChangeAccountPassword，设计文档第 9.1、14 节，T4）：原口令错误与登录共用失败计数
// 与锁定（防止借已登录会话暴力猜测口令），但不写登录日志（登录日志的事件集合不含改密）、不计 IP 维度。本人已认证，
// 锁定期内直接返回 ACCOUNT_LOCKED（不涉及枚举）。

// accountPasswordRead 是本人改密在只读快照中读到的状态。
type accountPasswordRead struct {
	user   *User
	stored *SecurityPolicy
}

// ChangeAccountPassword 修改调用者本人的口令，返回被吊销的其他会话数。顺序：只读快照读取本人、策略与当前会话（复核本人与
// 会话）→ 登录名维度限流 → Valkey 锁标记与库内锁定（ACCOUNT_LOCKED；平台租户在 Valkey 不可用时 UNAVAILABLE）→
// argon2id 校验原口令（错误计入失败次数并返回 PASSWORD_MISMATCH）→ 新口令不得与原口令相同、按生效策略校验并在事务外
// 哈希 → 事务：iam_user FOR UPDATE → 复核本人与会话 → 口令被并发修改返回 CONFLICT → 写入新口令 → 吊销除当前会话外的
// 全部会话 → 审计 user.password_changed。成功不清除失败计数（不是登录）。
func (uc *AuthUsecase) ChangeAccountPassword(ctx context.Context, password, newPassword string) (int, error) {
	tid, uid, sid, err := accountSelf(ctx)
	if err != nil {
		return 0, err
	}
	var r accountPasswordRead
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		var err error
		if r.user, err = uc.d.Users.GetUser(ctx, tid, uid, LockNone); err != nil {
			return err
		}
		if r.stored, err = uc.d.Policies.GetSecurityPolicy(ctx, tid); err != nil {
			return err
		}
		return accountCheckSelf(ctx, uc.d.Sessions, r.user, sid, uc.d.Clock.Now())
	})
	if err != nil {
		return 0, err
	}
	t, err := uc.d.Tenants.GetTenant(ctx, tid)
	if err != nil {
		return 0, err
	}
	u := r.user
	// 本人改密的尝试不带来源（ClientMeta 零值）：失败计数不计 IP 维度。
	att := &authAttempt{
		tenant: t, user: u, username: u.Username, code: t.Code, policy: uc.d.Bounds.Effective(r.stored, t.IsPlatform),
		subject: LoginSubject{TenantID: t.ID, TenantCode: t.Code, Username: u.Username}, start: uc.d.Clock.Now(),
	}
	if err := uc.d.Limiter.AllowLoginUser(ctx, att.subject); err != nil {
		return 0, err
	}
	if err := uc.accountPasswordLocked(ctx, att); err != nil {
		return 0, err
	}
	ok, err := uc.d.Passwords.Hasher().Verify(ctx, password, u.PasswordHash)
	if err != nil {
		return 0, err
	}
	if !ok {
		if err := uc.recordFailure(ctx, att, ""); err != nil {
			return 0, err
		}
		return 0, ErrPasswordMismatch
	}
	if newPassword == password {
		return 0, policyViolation(PasswordRuleReused)
	}
	change, err := uc.d.Passwords.Prepare(ctx, att.policy.Password, u.Username, newPassword, u.PasswordHash,
		u.PasswordHistory, false)
	if err != nil {
		return 0, err
	}
	var revoked []uuid.UUID
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		revoked, err = uc.accountPasswordTx(ctx, u, sid, change)
		return err
	})
	if err != nil {
		return 0, err
	}
	return len(revoked), nil
}

// accountPasswordLocked 判定本人是否处于锁定期：Valkey 锁标记或库内 locked_until 未到期返回 ACCOUNT_LOCKED
// （retry_after_seconds）。Valkey 不可用时把尝试标为降级（失败计数改用进程内计数），平台租户返回 UNAVAILABLE；其他
// Valkey 错误原样返回（fail closed）。
func (uc *AuthUsecase) accountPasswordLocked(ctx context.Context, att *authAttempt) error {
	now := uc.d.Clock.Now()
	until, locked, err := uc.d.LoginState.LockedUntil(ctx, att.subject)
	switch {
	case err != nil && !uc.stateFallback(att, err):
		return err
	case locked:
		return authLockedError(until, now)
	case att.degraded && att.platform():
		return ErrUnavailable.WithCause(att.degradedCause)
	case att.user.Locked(now):
		return authLockedError(*att.user.LockedUntil, now)
	}
	return nil
}

// accountPasswordTx 是本人改密的事务部分（锁顺序 iam_user → session）：返回被吊销的会话 ID。操作者为 context 中的本人。
func (uc *AuthUsecase) accountPasswordTx(ctx context.Context, before *User, sid uuid.UUID, change PasswordChange,
) ([]uuid.UUID, error) {
	tid, uid, now := before.TenantID, before.ID, uc.d.Clock.Now()
	u, err := uc.d.Users.GetUser(ctx, tid, uid, LockUpdate)
	if err != nil {
		return nil, err
	}
	if err := accountCheckSelf(ctx, uc.d.Sessions, u, sid, now); err != nil {
		return nil, err
	}
	if u.PasswordHash != before.PasswordHash || !slices.Equal(u.PasswordHistory, before.PasswordHistory) {
		return nil, ErrConflict
	}
	updated, err := uc.d.Users.SetPassword(ctx, tid, uid, change)
	if err != nil {
		return nil, err
	}
	revoked, err := uc.d.Versions.RevokeUserSessions(ctx, tid, uid, RevokePasswordChanged, sid)
	if err != nil {
		return nil, err
	}
	roles, err := uc.d.Grants.roles.SubjectRoles(ctx, tid, SubjectUser, uid)
	if err != nil {
		return nil, fmt.Errorf("读取用户角色: %w", err)
	}
	err = uc.d.Auditor.Record(ctx, userAudit(tid, uid, "password_changed", authUserView(u, roles, now),
		authUserView(updated, roles, now), nil, nil))
	return revoked, err
}
