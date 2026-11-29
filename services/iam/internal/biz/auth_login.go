package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/log"
)

// 本文件实现 Login 与 ChangeExpiredPassword（设计文档第 6.1 节，T4）：共用登录流水线（auth.go）与会话事务 openSession。

// authMethodPassword 是口令认证方式（会话 auth_methods 与令牌 amr）。
const authMethodPassword = "pwd"

// LoginInput 是 Login 与 ChangeExpiredPassword 的公共输入。
type LoginInput struct {
	// TenantCode 为租户编码；为空时取 login.default_tenant_code。
	TenantCode string
	// Username 为登录名（去首尾空白后按小写比较）。
	Username string
	// Password 为口令（Login）或原口令（ChangeExpiredPassword）。
	Password string
	// CaptchaID 与 CaptchaAnswer 为验证码；不需要验证码时被忽略（不消费）。
	CaptchaID     string
	CaptchaAnswer string
	// Client 为请求来源。
	Client ClientMeta
}

// Login 以口令登录：通过登录流水线后（需要时在事务外按当前参数重新哈希），在会话事务中建立会话并签发令牌。
func (uc *AuthUsecase) Login(ctx context.Context, in LoginInput) (*IssuedTokens, error) {
	att, err := uc.authenticate(ctx, in, authFlowLogin)
	if err != nil {
		return nil, err
	}
	// 第 14 步：全部拒绝判定之后才重新哈希，库内锁定或状态拒绝时不会因口令正确多做一次 argon2id（无口令预言机）。
	var rehash string
	if hasher := uc.d.Passwords.Hasher(); hasher.NeedsRehash(att.user.PasswordHash) {
		if rehash, err = hasher.Hash(ctx, in.Password); err != nil {
			if errors.Is(err, ErrUnavailable) {
				return nil, uc.unavailable(att, err)
			}
			return nil, fmt.Errorf("重新计算口令哈希: %w", err)
		}
	}
	return uc.openSession(ctx, att, rehash, nil)
}

// ChangeExpiredPassword 在口令已过期或需改密时以原口令修改口令（bootstrap 超级管理员的首次登录）：复用登录流水线的全部
// 判定，新口令按租户生效策略校验且不得与原口令相同；会话事务中写入新口令、吊销遗留会话并建立新会话。
func (uc *AuthUsecase) ChangeExpiredPassword(ctx context.Context, in LoginInput, newPassword string,
) (*IssuedTokens, error) {
	att, err := uc.authenticate(ctx, in, authFlowChangeExpired)
	if err != nil {
		return nil, err
	}
	policyRejected := func(err error) error {
		return uc.reject(ctx, att, authReject{result: LoginResultDenied, reason: LoginFailPasswordPolicy, err: err})
	}
	if newPassword == in.Password {
		return nil, policyRejected(policyViolation(PasswordRuleReused))
	}
	u := att.user
	change, err := uc.d.Passwords.Prepare(ctx, att.policy.Password, u.Username, newPassword, u.PasswordHash,
		u.PasswordHistory, false)
	switch {
	case errors.Is(err, ErrPasswordPolicy):
		return nil, policyRejected(err)
	case errors.Is(err, ErrUnavailable):
		return nil, uc.unavailable(att, err)
	case err != nil:
		return nil, err
	}
	return uc.openSession(ctx, att, "", &change)
}

// sessionOutcome 是会话事务的结果（fn 可重入：每次执行开头重置）。
type sessionOutcome struct {
	tokens *IssuedTokens
	// rejected 为锁内复核失败（已在同一事务写登录日志，提交后返回）。
	rejected *authReject
	padm     bool
}

// openSession 是 Login 与 ChangeExpiredPassword 共用的会话事务（设计第 6.1 节）。全局锁顺序：tenant FOR SHARE →
// iam_user FOR UPDATE → session。锁内复核租户与用户（期间被停用、禁用、删除、改密或锁定时不建会话并写登录日志）；
// 改密时写入新口令并吊销遗留会话；先读 perm_version 再读角色与数据范围；超过会话上限时挤下线最早的会话；插入会话、
// 写回认证列（含 rehash）、登录日志与审计，并在事务内签发令牌（失败则回滚，不留下没有令牌的会话）。
func (uc *AuthUsecase) openSession(ctx context.Context, att *authAttempt, rehash string, change *PasswordChange,
) (*IssuedTokens, error) {
	tid := att.tenant.ID
	sid := uc.d.IDs.New()
	salt, err := uc.d.RefreshTokens.NewSalt()
	if err != nil {
		return nil, fmt.Errorf("生成 refresh 盐: %w", err)
	}
	var out sessionOutcome
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		out = sessionOutcome{}
		u, r, err := uc.lockSessionUser(ctx, att)
		if err != nil || r != nil {
			out.rejected = r
			if err == nil {
				err = uc.d.LoginLog.WriteLoginLog(ctx, att.failureEntry(att.flow.event(), r.reason, uc.d.Clock.Now()))
			}
			return err
		}
		out.tokens, out.padm, err = uc.establish(ctx, att, u, sid, salt, rehash, change)
		return err
	})
	if err != nil {
		return nil, err
	}
	if out.rejected != nil {
		uc.observe(att, out.rejected.result)
		return nil, out.rejected.err
	}
	uc.clearFailures(ctx, att)
	uc.d.Metrics.TokenIssued("access")
	uc.d.Metrics.TokenIssued("refresh")
	uc.observe(att, LoginResultSucceeded)
	if out.padm {
		uc.d.Metrics.PlatformAdminLogin()
		log.From(ctx).InfoContext(ctx, "平台超级管理员登录", slog.String("user_id", att.user.ID.String()),
			slog.String("tenant_id", tid.String()), slog.String("session_id", sid.String()))
	}
	return out.tokens, nil
}

// lockSessionUser 是会话事务的锁内复核：tenant FOR SHARE（与停用租户串行）→ iam_user FOR UPDATE（并发登录互斥）。
// 复核失败返回拒绝（调用方在同一事务写登录日志）。
func (uc *AuthUsecase) lockSessionUser(ctx context.Context, att *authAttempt) (*User, *authReject, error) {
	tid, now := att.tenant.ID, uc.d.Clock.Now()
	t, err := uc.d.Auth.ShareTenant(ctx, tid)
	if err != nil {
		return nil, nil, err
	}
	if !t.Active() {
		return nil, &authReject{result: LoginResultDenied, reason: LoginFailTenantDisabled, err: ErrTenantDisabled}, nil
	}
	att.tenant = t
	u, err := uc.d.Users.GetUser(ctx, tid, att.user.ID, LockUpdate)
	switch {
	case errors.Is(err, ErrUserNotFound):
		return nil, &authReject{result: LoginResultFailed, reason: LoginFailUserChanged, err: ErrLoginFailed}, nil
	case err != nil:
		return nil, nil, err
	case u.PasswordHash != att.user.PasswordHash:
		return nil, &authReject{result: LoginResultFailed, reason: LoginFailUserChanged, err: ErrLoginFailed}, nil
	case !u.Active():
		return nil, &authReject{result: LoginResultDenied, reason: LoginFailUserDisabled, err: ErrUserDisabled}, nil
	case u.Locked(now):
		return nil, &authReject{result: LoginResultFailed, reason: LoginFailLocked, err: ErrLoginFailed}, nil
	case att.flow == authFlowLogin && authPasswordExpired(u, att.policy.Password, now):
		return nil, &authReject{
			result: LoginResultPasswordExpired, reason: LoginFailPasswordExpired, err: ErrPasswordExpired,
		}, nil
	}
	return u, nil, nil
}

// establish 在锁内复核通过后建立会话并签发令牌（会话事务的写入部分，以被认证用户为操作者）。返回令牌与是否为平台超级管理员。
func (uc *AuthUsecase) establish(ctx context.Context, att *authAttempt, u *User, sid uuid.UUID, salt []byte,
	rehash string, change *PasswordChange,
) (*IssuedTokens, bool, error) {
	t, tid, now := att.tenant, att.tenant.ID, uc.d.Clock.Now()
	actx := authenticatedAs(ctx, tid, u, sid)
	before := u
	if change != nil {
		updated, err := uc.d.Users.SetPassword(actx, tid, u.ID, *change)
		if err != nil {
			return nil, false, err
		}
		if _, err := uc.d.Versions.RevokeUserSessions(actx, tid, u.ID, RevokePasswordChanged, uuid.Nil); err != nil {
			return nil, false, err
		}
		u = updated
	}
	claims, grant, err := uc.issueClaims(actx, t, u, sid)
	if err != nil {
		return nil, false, err
	}
	if err := uc.enforceSessionLimit(actx, tid, u.ID, att.policy.Session.MaxSessionsPerUser, now); err != nil {
		return nil, false, err
	}
	sp := att.policy.Session
	s := &Session{
		ID: sid, TenantID: tid, UserID: u.ID, State: SessionActive, AuthMethods: []string{authMethodPassword},
		ClientIP: att.client.IP, UserAgent: att.client.UserAgent, RefreshSalt: salt, RefreshGeneration: 1,
		RefreshedAt: now, IdleExpireAt: now.Add(sp.IdleTimeout), AbsoluteExpireAt: now.Add(sp.AbsoluteTimeout),
		Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: "user:" + u.ID.String(),
		UpdatedBy: "user:" + u.ID.String(),
	}
	if err := uc.d.Sessions.InsertSession(actx, s); err != nil {
		return nil, false, err
	}
	if err := uc.d.Auth.RecordLoginSuccess(actx, tid, u.ID, now, att.client.IP, rehash); err != nil {
		return nil, false, err
	}
	err = uc.d.LoginLog.WriteLoginLog(actx, LoginLogEntry{
		TenantID: tid, UserID: u.ID, Username: att.username, Event: att.flow.event(), Succeeded: true,
		ClientIP: att.client.IP, UserAgent: att.client.UserAgent, SessionID: sid, At: now, By: s.CreatedBy,
	})
	if err != nil {
		return nil, false, err
	}
	audits := uc.sessionAudits(t, before, u, grant, s, change != nil, now)
	for i := range audits {
		if err := uc.d.Auditor.Record(actx, audits[i]); err != nil {
			return nil, false, err
		}
	}
	tokens, err := uc.sign(claims, s, u, att.policy.Password)
	if err != nil {
		return nil, false, err
	}
	return tokens, grant.PlatformAdmin, nil
}

// enforceSessionLimit 在插入新会话前按上限挤下线最早的会话（用户行已 FOR UPDATE，并发登录互斥，不会超过上限）。
func (uc *AuthUsecase) enforceSessionLimit(ctx context.Context, tid, uid uuid.UUID, limit int, now time.Time) error {
	ids, err := uc.d.Sessions.ActiveSessionIDs(ctx, tid, uid, now)
	if err != nil {
		return err
	}
	if len(ids) < limit {
		return nil
	}
	_, err = uc.d.Versions.RevokeSessions(ctx, tid, uid, ids[:len(ids)-limit+1], RevokeSessionLimit)
	return err
}

// sessionAudits 返回会话事务的审计：改密记 user.password_changed；平台超级管理员另记 session.created（告警级，
// 设计第 14 节 MFA 补偿控制）。操作者均为被认证用户本人。
func (uc *AuthUsecase) sessionAudits(t *Tenant, before, after *User, grant SubjectGrant, s *Session, changed bool,
	now time.Time,
) []AuditEntry {
	actor := UserActor(t.ID, after.ID, after.DisplayName, s.ID)
	var out []AuditEntry
	if changed {
		out = append(out, userAudit(t.ID, after.ID, "password_changed", authUserView(before, grant.Roles, now),
			authUserView(after, grant.Roles, now), nil, actor))
	}
	if grant.PlatformAdmin {
		out = append(out, sessionAudit(t.ID, "created", nil, s, actor))
	}
	return out
}
