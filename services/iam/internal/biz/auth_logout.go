package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 本文件实现 Logout 与本人会话吊销（设计文档第 6.2、9.1 节，T4）：只执行一条 UPDATE session（单把锁，不与刷新成环），
// 已结束的会话幂等成功（不写日志、不审计）。

// accountSelf 返回调用者本人：租户为操作者所属租户（代租户主体取 htid，即平台管理员本人所在的平台租户）、用户与会话
// 取自主体。主体缺失返回 UNAUTHENTICATED，非用户主体或租户 / 用户 ID 非法返回 PERMISSION_DENIED；主体没有会话或会话 ID
// 非法时 sessionID 为 uuid.Nil（由需要会话的方法判定）。
func accountSelf(ctx context.Context) (tenantID, userID, sessionID uuid.UUID, err error) {
	p, ok := principal.From(ctx)
	if !ok {
		return uuid.Nil, uuid.Nil, uuid.Nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	if p.Type != principal.TypeUser {
		return uuid.Nil, uuid.Nil, uuid.Nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "只允许用户本人调用")
	}
	tenantID, terr := uuid.Parse(p.ActorTenantID())
	userID, uerr := uuid.Parse(p.ID)
	if terr != nil || uerr != nil {
		return uuid.Nil, uuid.Nil, uuid.Nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户或用户标识")
	}
	if sid, err := uuid.Parse(p.SessionID); err == nil {
		sessionID = sid
	}
	return tenantID, userID, sessionID, nil
}

// Logout 注销调用者当前会话（取自访问令牌的 sid）；重复注销幂等成功。
func (uc *AuthUsecase) Logout(ctx context.Context) error {
	tid, uid, sid, err := accountSelf(ctx)
	if err != nil {
		return err
	}
	if sid == uuid.Nil {
		return ErrSessionNotFound
	}
	return uc.revokeOwnSession(ctx, tid, uid, sid)
}

// revokeOwnSession 吊销本人的会话 sid（Logout 与 RevokeAccountSession 共用，原因 logout）：一个事务内 UPDATE session
// 并发布 token.revoked；会话不存在或不属于本人返回 USER_SESSION_NOT_FOUND（metadata session_id）；已结束为幂等成功。
// 实际吊销时读回会话与用户，写登录日志（logout）与审计 session.revoked（操作者为 context 中的本人）。
func (uc *AuthUsecase) revokeOwnSession(ctx context.Context, tid, uid, sid uuid.UUID) error {
	return uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		revoked, err := uc.d.Versions.RevokeSessions(ctx, tid, uid, []uuid.UUID{sid}, RevokeLogout)
		if err != nil {
			return err
		}
		after, err := uc.d.Sessions.GetSession(ctx, tid, sid, LockNone)
		switch {
		case err != nil:
			return err
		case after.UserID != uid:
			return ErrSessionNotFound.WithMetadata("session_id", sid.String())
		case len(revoked) == 0:
			return nil
		}
		u, err := uc.d.Users.GetUser(ctx, tid, uid, LockNone)
		if err != nil {
			return err
		}
		err = uc.d.LoginLog.WriteLoginLog(ctx, LoginLogEntry{
			TenantID: tid, UserID: uid, Username: u.Username, Event: LoginEventLogout, Succeeded: true, SessionID: sid,
			At: uc.d.Clock.Now(), By: CreatedBy(ctx),
		})
		if err != nil {
			return err
		}
		return uc.d.Auditor.Record(ctx, sessionAudit(tid, "revoked", sessionBeforeRevoke(after), after, nil))
	})
}
