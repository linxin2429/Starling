package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件实现会话的审计与展示辅助（设计文档第 7.3、17 节，T4），以及管理员的会话管理 SessionService（设计第 9.1 节）：
// 调用方按自己的数据范围查看与吊销目标用户的会话，目标用户不存在或不可见一律返回 USER_SESSION_NOT_FOUND（BOLA）。

// auditEntitySession 是会话审计的实体（subject audit.iam.session.<action>）。
const auditEntitySession = "session"

// sessionAudit 构造一条会话审计（资源 iam.iot/Session、users/{user}/sessions/{session}）；before / after 为 nil
// 表示无前值 / 后值，ChangedFields 由比较生成。
func sessionAudit(tid uuid.UUID, action string, before, after *Session, actor *Actor) AuditEntry {
	e := AuditEntry{
		TenantID: tid, Entity: auditEntitySession, Action: action, ResourceType: SessionResourceType, Actor: actor,
	}
	if before != nil {
		e.Old, e.ResourceName = before, before.ResourceName()
	}
	if after != nil {
		e.New, e.ResourceName = after, after.ResourceName()
	}
	return e
}

// sessionBeforeRevoke 由吊销后读回的会话还原吊销前的值（吊销语句只改变状态、吊销时间与原因，并递增 revision）。
func sessionBeforeRevoke(after *Session) *Session {
	before := after.Clone()
	before.State, before.RevokedAt, before.RevokeReason, before.Revision = SessionActive, nil, "", after.Revision-1
	return before
}

// presentSession 返回会话的展示副本：active 但已到过期时间的会话显示为 expired（只改副本，不写库；落库由清理任务完成）。
func presentSession(s *Session, now time.Time) *Session {
	c := s.Clone()
	c.State = s.EffectiveState(now)
	return c
}

// SessionDeps 是管理员会话用例的依赖。
type SessionDeps struct {
	Tx       Transactor
	Callers  *CallerResolver
	Grants   *GrantChecker
	Users    UserRepo
	Sessions SessionRepo
	Versions *Versions
	Auditor  Auditor
	Clock    Clock
}

// SessionUsecase 实现 SessionService（管理员查看与吊销用户会话）。租户为调用方操作的租户（代租户时为目标租户）。
type SessionUsecase struct{ d SessionDeps }

// NewSessionUsecase 创建管理员会话用例。
func NewSessionUsecase(d SessionDeps) *SessionUsecase { return &SessionUsecase{d: d} }

// SessionList 是一页会话与满足条件的总数（同一快照）。
type SessionList struct {
	Sessions []*Session
	Total    int64
}

// sessionNotFound 返回会话不存在错误；sid 非零时带 metadata session_id。
func sessionNotFound(sid uuid.UUID) error {
	if sid == uuid.Nil {
		return ErrSessionNotFound
	}
	return ErrSessionNotFound.WithMetadata("session_id", sid.String())
}

// sessionTargetVisible 判定目标用户对调用方可见（ManageScopeOnly：padm 放行，否则按数据范围）；不可见返回
// USER_SESSION_NOT_FOUND（sid 非零时带 metadata session_id），与「用户不存在」不可区分。Get、Revoke 与 List（具体用户）共用。
func sessionTargetVisible(ctx context.Context, g *GrantChecker, c *Caller, u *User, sid uuid.UUID) error {
	err := g.CheckManageUser(ctx, c, u, nil, ManageScopeOnly)
	if errors.Is(err, ErrUserNotFound) {
		return sessionNotFound(sid)
	}
	return err
}

// sessionTarget 读取目标用户（按 lock 加锁）并判定可见性：用户不存在（含已删除）与不可见同样返回
// USER_SESSION_NOT_FOUND。
func (uc *SessionUsecase) sessionTarget(ctx context.Context, c *Caller, userID, sid uuid.UUID, lock LockMode) error {
	u, err := uc.d.Users.GetUser(ctx, c.TenantID(), userID, lock)
	if errors.Is(err, ErrUserNotFound) {
		return sessionNotFound(sid)
	}
	if err != nil {
		return err
	}
	return sessionTargetVisible(ctx, uc.d.Grants, c, u, sid)
}

// Get 读取用户 userID 的会话 sessionID（GetSession）：会话须属于该用户、用户须存在且对调用方可见；
// active 但已过期的会话显示为 expired。
func (uc *SessionUsecase) Get(ctx context.Context, userID, sessionID uuid.UUID) (*Session, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var out *Session
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		s, err := uc.d.Sessions.GetSession(ctx, tid, sessionID, LockNone)
		if err != nil {
			return err
		}
		if s.UserID != userID {
			return sessionNotFound(sessionID)
		}
		if err := uc.sessionTarget(ctx, c, userID, sessionID, LockNone); err != nil {
			return err
		}
		out = s
		return nil
	})
	if err != nil {
		return nil, err
	}
	return presentSession(out, uc.d.Clock.Now()), nil
}

// List 分页列出会话（ListSessions）：userID 为 uuid.Nil 表示全部可见用户（可见性由数据范围的 SQL 子查询实现），
// 否则目标用户须存在且可见。列表与总数读自同一快照；page 由 service 解析（多取 1 条判断下一页）。
func (uc *SessionUsecase) List(ctx context.Context, userID uuid.UUID, f SessionFilter, page listing.Page,
) (*SessionList, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	now := uc.d.Clock.Now()
	var out SessionList
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		if userID != uuid.Nil {
			if err := uc.sessionTarget(ctx, c, userID, uuid.Nil, LockNone); err != nil {
				return err
			}
		}
		scope := c.OrgScope()
		sessions, err := uc.d.Sessions.ListSessions(ctx, tid, userID, f, now, scope, page)
		if err != nil {
			return err
		}
		total, err := uc.d.Sessions.CountSessions(ctx, tid, userID, f, now, scope)
		if err != nil {
			return err
		}
		out = SessionList{Sessions: sessions, Total: total}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for i, s := range out.Sessions {
		out.Sessions[i] = presentSession(s, now)
	}
	return &out, nil
}

// Revoke 强制吊销用户 userID 的会话 sessionID（RevokeSession，原因 force_logout）：一个事务内 iam_user FOR SHARE
// （与登录的 FOR UPDATE 互斥）→ UPDATE session 并发布 token.revoked；实际吊销时审计 session.revoked。库中已结束
// （revoked / expired）的会话幂等返回当前状态（不审计）；active 但已到过期时间、清理任务尚未落库的会话照常吊销
// （拦住其剩余的访问令牌），返回 revoked。不写登录日志（不是用户本人的操作）。
func (uc *SessionUsecase) Revoke(ctx context.Context, userID, sessionID uuid.UUID) (*Session, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var out *Session
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		if err := uc.sessionTarget(ctx, c, userID, sessionID, LockShare); err != nil {
			return err
		}
		revoked, err := uc.d.Versions.RevokeSessions(ctx, tid, userID, []uuid.UUID{sessionID}, RevokeForceLogout)
		if err != nil {
			return err
		}
		after, err := uc.d.Sessions.GetSession(ctx, tid, sessionID, LockNone)
		switch {
		case err != nil:
			return err
		case after.UserID != userID:
			return sessionNotFound(sessionID)
		}
		out = after
		if len(revoked) == 0 {
			return nil
		}
		return uc.d.Auditor.Record(ctx, sessionAudit(tid, "revoked", sessionBeforeRevoke(after), after, nil))
	})
	if err != nil {
		return nil, err
	}
	return presentSession(out, uc.d.Clock.Now()), nil
}
