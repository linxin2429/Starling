package data

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 会话状态过滤的条件（参数均为 now）：ACTIVE 只含未过期的有效会话；EXPIRED 含已落库为 expired 的会话与
// active 但已过期（尚未被清理任务落库）的会话；REVOKED 为已吊销。
const (
	sessionActiveCondition = "session.state = 'active' AND session.idle_expire_at > ? AND " +
		"session.absolute_expire_at > ?"
	sessionExpiredCondition = "(session.state = 'expired' OR (session.state = 'active' AND " +
		"(session.idle_expire_at <= ? OR session.absolute_expire_at <= ?)))"
	sessionRevokedCondition = "session.state = 'revoked'"
)

// SessionRepo 实现 biz.SessionRepo。全部方法只在 Transactor 的事务内工作（行锁只在事务内有效，RLS 依赖事务内的租户设置）。
type SessionRepo struct{ d *Data }

var _ biz.SessionRepo = (*SessionRepo)(nil)

// NewSessionRepo 创建会话仓储。
func NewSessionRepo(d *Data) *SessionRepo { return &SessionRepo{d: d} }

func sessionNotFound(id uuid.UUID) error {
	return biz.ErrSessionNotFound.WithMetadata("session_id", id.String())
}

// GetSession 实现 biz.SessionRepo。
func (r *SessionRepo) GetSession(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode,
) (*biz.Session, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := withLock(tx.Select(sessionColumns).Where("tenant_id = ? AND id = ?", tenantID, id), lock)
	if err != nil {
		return nil, err
	}
	var row sessionModel
	err = q.Take(&row).Error
	if isNotFound(err) {
		return nil, sessionNotFound(id)
	}
	if err != nil {
		return nil, wrap("读取会话", err)
	}
	return sessionFromRow(&row)
}

// InsertSession 实现 biz.SessionRepo。
func (r *SessionRepo) InsertSession(ctx context.Context, s *biz.Session) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	row := sessionToRow(s)
	if err := tx.Select(sessionColumns).Create(&row).Error; err != nil {
		return wrap("创建会话", err)
	}
	return nil
}

// ActiveSessionIDs 实现 biz.SessionRepo。
func (r *SessionRepo) ActiveSessionIDs(ctx context.Context, tenantID, userID uuid.UUID, now time.Time,
) ([]uuid.UUID, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now = now.UTC()
	var ids []uuid.UUID
	err = tx.Model(&sessionModel{}).Where("session.tenant_id = ? AND session.user_id = ?", tenantID, userID).
		Where(sessionActiveCondition, now, now).Order("session.created_at, session.id").Pluck("id", &ids).Error
	if err != nil {
		return nil, wrap("读取用户的有效会话", err)
	}
	return ids, nil
}

// RotateSession 实现 biz.SessionRepo：轮换不是状态变化，不递增 revision。
func (r *SessionRepo) RotateSession(ctx context.Context, tenantID, id uuid.UUID, generation int64,
	refreshedAt, idleExpireAt, absoluteExpireAt time.Time,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	res := tx.Model(&sessionModel{}).Where("tenant_id = ? AND id = ? AND state = 'active'", tenantID, id).
		Updates(map[string]any{
			"refresh_generation": generation, "refreshed_at": refreshedAt.UTC(), "idle_expire_at": idleExpireAt.UTC(),
			"absolute_expire_at": absoluteExpireAt.UTC(), "updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
		})
	if res.Error != nil {
		return wrap("轮换会话", res.Error)
	}
	if res.RowsAffected == 0 {
		return sessionNotFound(id)
	}
	return nil
}

// ListUserSessions 实现 biz.SessionRepo。
func (r *SessionRepo) ListUserSessions(ctx context.Context, tenantID, userID uuid.UUID, now time.Time, limit int,
) ([]*biz.Session, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now = now.UTC()
	var rows []sessionModel
	err = tx.Select(sessionColumns).Where("session.tenant_id = ? AND session.user_id = ?", tenantID, userID).
		Where(sessionActiveCondition, now, now).Order("session.created_at DESC, session.id DESC").Limit(limit).
		Find(&rows).Error
	if err != nil {
		return nil, wrap("列出用户的会话", err)
	}
	return sessionsFromRows(rows)
}

// scopedSessions 构造会话列表的查询：租户、用户（uuid.Nil 为全部）、状态过滤与可见性（会话的用户须在
// scope 可见的未删除用户子查询内，与 UserRepo 列表同一语义）。scope 不允许看到任何数据时 ok 为 false，
// 返回的查询不得执行。
func (r *SessionRepo) scopedSessions(ctx context.Context, tenantID, userID uuid.UUID, f biz.SessionFilter,
	now time.Time, scope biz.OrgScope,
) (q *gorm.DB, ok bool, err error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, false, err
	}
	now = now.UTC()
	q = tx.Model(&sessionModel{}).Where("session.tenant_id = ?", tenantID)
	switch f.State {
	case "", biz.SessionActive:
		q = q.Where(sessionActiveCondition, now, now)
	case biz.SessionExpired:
		q = q.Where(sessionExpiredCondition, now, now)
	case biz.SessionRevoked:
		q = q.Where(sessionRevokedCondition)
	default:
		return nil, false, fmt.Errorf("未知的会话状态过滤 %q", f.State)
	}
	if userID != uuid.Nil {
		q = q.Where("session.user_id = ?", userID)
	}
	users, ok, err := (&UserRepo{d: r.d}).scopedUsers(ctx, tenantID, nil, scope)
	if err != nil || !ok {
		return nil, false, err
	}
	return q.Where("session.user_id IN (?)", users.Select("iam_user.id")), true, nil
}

// ListSessions 实现 biz.SessionRepo。
func (r *SessionRepo) ListSessions(ctx context.Context, tenantID, userID uuid.UUID, f biz.SessionFilter,
	now time.Time, scope biz.OrgScope, page listing.Page,
) ([]*biz.Session, error) {
	q, ok, err := r.scopedSessions(ctx, tenantID, userID, f, now, scope)
	if err != nil {
		return nil, err
	}
	if !ok {
		return []*biz.Session{}, nil
	}
	var rows []sessionModel
	q = db.ApplyPage(q.Select(sessionColumns).Order("session.created_at DESC, session.id DESC"), page)
	if err := q.Find(&rows).Error; err != nil {
		return nil, wrap("列出会话", err)
	}
	return sessionsFromRows(rows)
}

// CountSessions 实现 biz.SessionRepo。
func (r *SessionRepo) CountSessions(ctx context.Context, tenantID, userID uuid.UUID, f biz.SessionFilter,
	now time.Time, scope biz.OrgScope,
) (int64, error) {
	q, ok, err := r.scopedSessions(ctx, tenantID, userID, f, now, scope)
	if err != nil || !ok {
		return 0, err
	}
	var n int64
	if err := q.Count(&n).Error; err != nil {
		return 0, wrap("统计会话", err)
	}
	return n, nil
}
