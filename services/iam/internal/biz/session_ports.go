package biz

import (
	"context"
	"net/netip"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义会话（session 表）的领域模型与仓储端口（T4，设计第 7.3、8.2 节），由 internal/data 实现。

// SessionState 是会话状态（session.state）。
type SessionState string

// 会话状态。active 但已过期的会话在读取时判定为过期，由清理任务落库为 expired。
const (
	SessionActive  SessionState = "active"
	SessionRevoked SessionState = "revoked"
	SessionExpired SessionState = "expired"
)

// SessionRevokeTenantDisabled 是清理任务落库停用租户会话的 revoke_reason（不发布 token.revoked：apigw 按
// tenant.disabled 封禁整个租户）。
const SessionRevokeTenantDisabled = "tenant_disabled"

// SessionResourceType 是会话的资源类型。
const SessionResourceType = "iam.iot/Session"

// Session 是登录会话（一个会话即一个 refresh 令牌族，ADR-0026）。
type Session struct {
	ID, TenantID, UserID uuid.UUID
	State                SessionState
	// AuthMethods 为认证方式（令牌 amr），P1 为 pwd。
	AuthMethods []string
	// ClientIP 为登录时的可信客户端 IP；零值表示来源不可信或未知。
	ClientIP netip.Addr
	// UserAgent 为登录时的可信 User-Agent。
	UserAgent string
	// RefreshSalt 为 refresh MAC 的随机盐（32 字节），创建后不变。
	RefreshSalt []byte
	// RefreshGeneration 为当前 refresh 代数（≥ 1）。
	RefreshGeneration int64
	// RefreshedAt 为最近一次登录或刷新的时间；IdleExpireAt 与 AbsoluteExpireAt 为空闲与绝对过期时间。
	RefreshedAt, IdleExpireAt, AbsoluteExpireAt time.Time
	// RevokedAt 与 RevokeReason 为吊销时间与原因；未吊销时为 nil 与空串。
	RevokedAt    *time.Time
	RevokeReason string
	Revision     int64
	CreatedAt    time.Time
	UpdatedAt    time.Time
	CreatedBy    string
	UpdatedBy    string
}

// ExpireAt 返回会话的过期时间：空闲与绝对过期时间中较早者。
func (s *Session) ExpireAt() time.Time {
	if s.AbsoluteExpireAt.Before(s.IdleExpireAt) {
		return s.AbsoluteExpireAt
	}
	return s.IdleExpireAt
}

// EffectiveState 返回 now 时刻的有效状态：active 但已到过期时间的会话为 expired。
func (s *Session) EffectiveState(now time.Time) SessionState {
	if s.State == SessionActive && !now.Before(s.ExpireAt()) {
		return SessionExpired
	}
	return s.State
}

// Clone 返回深拷贝。
func (s *Session) Clone() *Session {
	c := *s
	c.AuthMethods = slices.Clone(s.AuthMethods)
	c.RefreshSalt = slices.Clone(s.RefreshSalt)
	if s.RevokedAt != nil {
		at := *s.RevokedAt
		c.RevokedAt = &at
	}
	return &c
}

// ResourceName 返回资源名 users/{user}/sessions/{session}。
func (s *Session) ResourceName() string {
	return "users/" + s.UserID.String() + "/sessions/" + s.ID.String()
}

// SessionFilter 是会话列表的过滤；State 为空等同 SessionActive。
type SessionFilter struct {
	// State 为 SessionActive（未过期的有效会话）、SessionExpired（已落库为过期，或 active 但已过期）或 SessionRevoked。
	State SessionState
}

// SessionRepo 是会话仓储（data 实现）。全部方法必须在该租户的事务内调用。
type SessionRepo interface {
	// GetSession 按 ID 读取（LockNone 或 LockUpdate）；不存在返回 ErrSessionNotFound（metadata session_id）。
	GetSession(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*Session, error)
	// InsertSession 写入新会话（全部列由调用方填写）。
	InsertSession(ctx context.Context, s *Session) error
	// ActiveSessionIDs 返回用户未过期的 active 会话，按 created_at, id 升序。
	ActiveSessionIDs(ctx context.Context, tenantID, userID uuid.UUID, now time.Time) ([]uuid.UUID, error)
	// RotateSession 写入新代数与过期时间（state 须为 active，否则 ErrSessionNotFound）；updated_by 取 context 主体。
	// 轮换不是状态变化，不递增 revision。
	RotateSession(ctx context.Context, tenantID, id uuid.UUID, generation int64,
		refreshedAt, idleExpireAt, absoluteExpireAt time.Time) error
	// ListUserSessions 返回用户未过期的 active 会话（created_at 降序，至多 limit 个）。
	ListUserSessions(ctx context.Context, tenantID, userID uuid.UUID, now time.Time, limit int) ([]*Session, error)
	// ListSessions 按过滤与可见性列出会话（created_at、id 降序）：userID 为 uuid.Nil 表示全部用户；
	// 会话的用户须为 scope 可见的未删除用户。
	ListSessions(ctx context.Context, tenantID, userID uuid.UUID, f SessionFilter, now time.Time, scope OrgScope,
		page listing.Page) ([]*Session, error)
	// CountSessions 统计 ListSessions 同样条件下的会话总数。
	CountSessions(ctx context.Context, tenantID, userID uuid.UUID, f SessionFilter, now time.Time,
		scope OrgScope) (int64, error)
}

// SessionCleanupRepo 是会话清理的批量写；每个方法处理一批（FOR UPDATE SKIP LOCKED）、返回影响行数，
// 必须在该租户的事务内调用。
type SessionCleanupRepo interface {
	// RevokeCreatedBefore 把 created_at 早于 before 的 active 会话置为 revoked（tenant_disabled），不发事件。
	RevokeCreatedBefore(ctx context.Context, tenantID uuid.UUID, before, now time.Time, limit int) (int, error)
	// MarkExpired 把已到过期时间的 active 会话置为 expired。
	MarkExpired(ctx context.Context, tenantID uuid.UUID, now time.Time, limit int) (int, error)
	// DeleteEnded 删除结束时间早于 endedBefore 的非 active 会话。
	DeleteEnded(ctx context.Context, tenantID uuid.UUID, endedBefore time.Time, limit int) (int, error)
}

// SessionCleanupMetrics 记录清理吊销的会话（data.Metrics 满足）。
type SessionCleanupMetrics interface {
	SessionsRevoked(reason string, n int)
}
