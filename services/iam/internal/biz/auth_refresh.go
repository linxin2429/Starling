package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 本文件实现 RefreshToken（设计文档第 6.2 节、ADR-0026，T4）：MAC 在只读快照中先于加锁校验（伪造的令牌不取任何行锁、
// 不触发吊销、不消耗会话限流额度），通过后按会话限流，再按 tenant FOR SHARE → iam_user FOR SHARE → session FOR UPDATE
// 加锁复核。加锁后的判定顺序：会话状态 / 过期 → 代数（重放以 system:iam 吊销并提交后返回 REFRESH_TOKEN_REUSED）→
// 租户停用 → sessions_not_before → 用户 → 登录 IP 白名单。空闲超时按当前策略计算，绝对超时取登录时与当前策略中较早者。

// refreshOutcome 是刷新事务的结果（fn 可重入：每次执行开头重置）。
type refreshOutcome struct {
	tokens *IssuedTokens
	// result 为指标 iot_iam_token_refresh_total 的 result 标签。
	result string
	// err 为拒绝的错误（提交后返回）。
	err error
}

// reject 把结果设为拒绝（result 为 invalid / reused）。
func (o *refreshOutcome) reject(result string, err error) {
	o.result, o.err = result, err
}

// Refresh 用 refresh token 换取新的访问令牌并轮换 refresh token；宽限期内重复提交上一代令牌得到相同的新令牌，
// 超出宽限或更旧的代数视为重放，吊销整个会话。
func (uc *AuthUsecase) Refresh(ctx context.Context, raw string, client ClientMeta) (*IssuedTokens, error) {
	if !client.Trusted {
		if err := uc.d.Limiter.AllowUntrusted(ctx, client.Peer); err != nil {
			return nil, uc.refreshLimited(err)
		}
	}
	tok, err := uc.d.RefreshTokens.Decode(raw)
	if err != nil {
		if errors.Is(err, ErrRefreshTokenInvalid) {
			uc.d.Metrics.TokenRefreshed(RefreshResultInvalid)
		}
		return nil, err
	}
	uid, err := uc.refreshVerify(ctx, tok)
	if err != nil {
		return nil, err
	}
	if uid == uuid.Nil {
		uc.d.Metrics.TokenRefreshed(RefreshResultInvalid)
		return nil, ErrRefreshTokenInvalid
	}
	traceTenant(ctx, tok.TenantID)
	if err := uc.d.Limiter.AllowRefresh(ctx, tok.SessionID); err != nil {
		return nil, uc.refreshLimited(err)
	}
	var out refreshOutcome
	err = uc.d.Tx.InTx(ctx, tok.TenantID, func(ctx context.Context) error {
		out = refreshOutcome{}
		return uc.refreshLocked(ctx, tok, uid, client, &out)
	})
	if err != nil {
		return nil, err
	}
	uc.d.Metrics.TokenRefreshed(out.result)
	if out.err != nil {
		return nil, out.err
	}
	uc.d.Metrics.TokenIssued("access")
	uc.d.Metrics.TokenIssued("refresh")
	return out.tokens, nil
}

// refreshLimited 处理限流判定的错误：RATE_LIMITED 记 invalid 指标后原样返回，其他错误原样返回。
func (uc *AuthUsecase) refreshLimited(err error) error {
	if errorx.IsReason(err, errorx.ReasonRateLimited) {
		uc.d.Metrics.TokenRefreshed(RefreshResultInvalid)
	}
	return err
}

// refreshVerify 是 MAC 预检：在令牌租户的只读快照中不加锁读取会话，用其盐重算 MAC 并常量时间比较，通过时返回会话的
// 用户 ID。会话不存在（含令牌中的租户不存在，RLS 下读不到）或 MAC 不符返回 uuid.Nil。盐与 user_id 在会话创建后不变，
// 因此预检可以放在加锁事务之外。
func (uc *AuthUsecase) refreshVerify(ctx context.Context, tok RefreshToken) (uuid.UUID, error) {
	var s *Session
	err := uc.d.Tx.InSnapshot(ctx, tok.TenantID, func(ctx context.Context) error {
		var err error
		s, err = uc.d.Sessions.GetSession(ctx, tok.TenantID, tok.SessionID, LockNone)
		if errors.Is(err, ErrSessionNotFound) {
			s = nil
			return nil
		}
		return err
	})
	if err != nil || s == nil || !uc.d.RefreshTokens.Verify(tok, s.RefreshSalt) {
		return uuid.Nil, err
	}
	return s.UserID, nil
}

// refreshLocked 是刷新事务（锁顺序 tenant FOR SHARE → iam_user FOR SHARE → session FOR UPDATE）：加锁复核后按代数
// 轮换、宽限重发或判定重放；拒绝时只设置结果并返回 nil（重放的吊销与登录日志随事务提交）。uid 为预检读到的会话用户。
func (uc *AuthUsecase) refreshLocked(ctx context.Context, tok RefreshToken, uid uuid.UUID, client ClientMeta,
	out *refreshOutcome,
) error {
	now := uc.d.Clock.Now()
	rows, err := uc.refreshLockRows(ctx, tok, uid)
	if err != nil {
		return err
	}
	if rows == nil {
		out.reject(RefreshResultInvalid, ErrRefreshTokenInvalid)
		return nil
	}
	s := rows.session
	cur := s.RefreshGeneration
	switch {
	case s.State != SessionActive || !now.Before(s.IdleExpireAt) || !now.Before(rows.absolute):
		out.reject(RefreshResultInvalid, ErrRefreshTokenInvalid)
		return nil
	case tok.Generation > cur:
		out.reject(RefreshResultInvalid, ErrRefreshTokenInvalid)
		return nil
	case tok.Generation < cur-1 || (tok.Generation == cur-1 && now.Sub(s.RefreshedAt) > uc.d.ReuseGrace):
		return uc.refreshReused(ctx, s, rows.user, client, now, out)
	}
	if err := uc.refreshStatus(rows, client); err != nil {
		out.reject(RefreshResultInvalid, err)
		return nil
	}
	return uc.refreshIssue(ctx, rows, tok.Generation == cur, now, out)
}

// refreshRows 是刷新事务加锁读取的行与生效策略。
type refreshRows struct {
	tenant  *Tenant
	session *Session
	// user 为会话的用户；nil 表示已删除。
	user   *User
	policy SecurityPolicy
	// absolute 为生效的绝对过期时间：登录时的值与「创建时间 + 当前策略的绝对超时」中较早者（策略收紧时缩短，放宽时不延长）。
	absolute time.Time
}

// refreshLockRows 按锁顺序读取：tenant FOR SHARE → iam_user FOR SHARE（已删除为 nil：删除用户时已在同一事务吊销其
// 会话，会话判定会先命中）→ session FOR UPDATE → 安全策略（不加锁）。租户或会话不存在返回 nil。
func (uc *AuthUsecase) refreshLockRows(ctx context.Context, tok RefreshToken, uid uuid.UUID) (*refreshRows, error) {
	tid := tok.TenantID
	t, err := uc.d.Auth.ShareTenant(ctx, tid)
	switch {
	case errors.Is(err, ErrTenantNotFound):
		return nil, nil
	case err != nil:
		return nil, err
	}
	u, err := uc.d.Users.GetUser(ctx, tid, uid, LockShare)
	switch {
	case errors.Is(err, ErrUserNotFound):
		u = nil
	case err != nil:
		return nil, err
	}
	s, err := uc.d.Sessions.GetSession(ctx, tid, tok.SessionID, LockUpdate)
	switch {
	case errors.Is(err, ErrSessionNotFound):
		return nil, nil
	case err != nil:
		return nil, err
	}
	stored, err := uc.d.Policies.GetSecurityPolicy(ctx, tid)
	if err != nil {
		return nil, err
	}
	rows := &refreshRows{
		tenant: t, session: s, user: u, policy: uc.d.Bounds.Effective(stored, t.IsPlatform),
		absolute: s.AbsoluteExpireAt,
	}
	if limit := s.CreatedAt.Add(rows.policy.Session.AbsoluteTimeout); limit.Before(rows.absolute) {
		rows.absolute = limit
	}
	return rows, nil
}

// refreshIssue 签发新令牌：rotate 为真时轮换（代数 +1，空闲超时按当前策略重新计算，绝对过期取生效值；不是状态变化，
// 不递增 revision）；否则为宽限重发（不写库，按当前代重算 refresh token——MAC 确定，与轮换时返回的文本相同）。
// 先读 perm_version 再读角色与数据范围，写入以被认证用户为操作者。
func (uc *AuthUsecase) refreshIssue(ctx context.Context, rows *refreshRows, rotate bool, now time.Time,
	out *refreshOutcome,
) error {
	t, u, s := rows.tenant, rows.user, rows.session
	actx := authenticatedAs(ctx, t.ID, u, s.ID)
	next := s.Clone()
	next.AbsoluteExpireAt = rows.absolute
	out.result = RefreshResultGraceReissued
	if rotate {
		next.RefreshGeneration, next.RefreshedAt = s.RefreshGeneration+1, now
		next.IdleExpireAt = now.Add(rows.policy.Session.IdleTimeout)
		err := uc.d.Sessions.RotateSession(actx, t.ID, s.ID, next.RefreshGeneration, next.RefreshedAt,
			next.IdleExpireAt, next.AbsoluteExpireAt)
		if err != nil {
			return err
		}
		out.result = RefreshResultRotated
	}
	claims, _, err := uc.issueClaims(actx, t, u, s.ID)
	if err != nil {
		return err
	}
	out.tokens, err = uc.sign(claims, next, u, rows.policy.Password)
	return err
}

// refreshReused 处理重放：以 system:iam 吊销会话（发布 token.revoked）并写登录日志，提交后返回 REFRESH_TOKEN_REUSED。
// 提交者未经认证，吊销的 updated_by、事件与日志的操作者都是 system:iam。
func (uc *AuthUsecase) refreshReused(ctx context.Context, s *Session, u *User, client ClientMeta, now time.Time,
	out *refreshOutcome,
) error {
	sctx := SystemContext(ctx, "iam")
	_, err := uc.d.Versions.RevokeSessions(sctx, s.TenantID, s.UserID, []uuid.UUID{s.ID}, RevokeRefreshTokenReused)
	if err != nil {
		return err
	}
	e := LoginLogEntry{
		TenantID: s.TenantID, UserID: s.UserID, Event: LoginEventRefreshTokenReused,
		FailureReason: LoginFailRefreshTokenReused, ClientIP: client.IP, UserAgent: client.UserAgent, SessionID: s.ID,
		At: now, By: authSystemActor,
	}
	if u != nil {
		e.Username = u.Username
	}
	if err := uc.d.LoginLog.WriteLoginLog(sctx, e); err != nil {
		return err
	}
	out.reject(RefreshResultReused, ErrRefreshTokenReused)
	return nil
}

// refreshStatus 是代数判定之后的状态判定：租户停用 → 会话建立于租户停用之前（含时钟余量）→ 用户已删除 / 禁用 →
// 登录 IP 白名单（与登录相同的判定，含平台租户强制白名单与不可信来源）。
func (uc *AuthUsecase) refreshStatus(rows *refreshRows, client ClientMeta) error {
	t, s, u := rows.tenant, rows.session, rows.user
	switch {
	case !t.Active():
		return ErrTenantDisabled
	case t.SessionsNotBefore != nil && s.CreatedAt.Before(t.SessionsNotBefore.Add(AuthSessionsNotBeforeSkew)):
		return ErrRefreshTokenInvalid
	case u == nil:
		return ErrRefreshTokenInvalid
	case !u.Active():
		return ErrUserDisabled
	case !uc.allowsLoginIP(t.IsPlatform, &rows.policy, client):
		return ErrLoginIPDenied
	}
	return nil
}
