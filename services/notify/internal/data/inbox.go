package data

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type inboxRow struct {
	ID, UserID, DispatchID                  uuid.UUID
	CreatedAt, UpdatedAt, ReadAt, DeletedAt time.Time
	Revision                                int64
	ContentCipher                           []byte
}

const inboxFields = `m.id,m.user_id,m.dispatch_id,m.created_at,m.updated_at,m.read_at,
 m.deleted_at,m.revision,m.content_cipher`

func (s *Store) decodeInbox(ctx context.Context, t uuid.UUID, row inboxRow) (*biz.InboxMessage, error) {
	m := &biz.InboxMessage{
		ID: row.ID, UserID: row.UserID, DispatchID: row.DispatchID,
		CreatedAt: row.CreatedAt.UTC(), UpdatedAt: row.UpdatedAt.UTC(),
		ReadAt: row.ReadAt.UTC(), DeletedAt: row.DeletedAt.UTC(), Revision: row.Revision,
	}
	if !m.DeletedAt.IsZero() {
		return m, nil
	}
	content, err := unpack[biz.InboxMessage](ctx, s, t, "inbox_message", "content",
		encrypted{row.ID, row.ContentCipher})
	if err != nil {
		return nil, err
	}
	if content.UserID != row.UserID || content.DispatchID != row.DispatchID || content.ID != row.ID {
		return nil, biz.ErrIntegrity
	}
	m.Title, m.Body, m.Category = content.Title, content.Body, content.Category
	return m, nil
}

// Inbox 用非分区唯一键锁定本人、消息与精确分区时刻，删除墓碑只供幂等判断。
func (s *Store) Inbox(ctx context.Context, a biz.Actor, id uuid.UUID, locked bool) (*biz.InboxMessage, error) {
	return read(ctx, s, a.TenantID, func(ctx context.Context, tx *gorm.DB) (*biz.InboxMessage, error) {
		q := "SELECT " + inboxFields + ` FROM inbox_message m
 JOIN inbox_identity k ON k.tenant_id=m.tenant_id AND k.inbox_id=m.id AND k.inbox_at=m.created_at
 AND k.user_id=m.user_id WHERE m.tenant_id=? AND m.user_id=? AND m.id=? AND m.created_at>=?`
		if locked {
			q += " FOR UPDATE OF m"
		}
		var row inboxRow
		if err := one(tx.Raw(q, a.TenantID, a.UserID, id, s.now().Add(-retention)), &row); err != nil {
			return nil, err
		}
		return s.decodeInbox(ctx, a.TenantID, row)
	})
}

func page(q *gorm.DB, p biz.Page, now time.Time) *gorm.DB {
	start := now.Add(-retention)
	if p.Start.After(start) {
		start = p.Start
	}
	end := now.Add(time.Microsecond)
	if !p.End.IsZero() && p.End.Before(end) {
		end = p.End
	}
	q = q.Where("m.created_at>=? AND m.created_at<?", start, end)
	if !p.Before.IsZero() {
		q = q.Where("(m.created_at,m.id)<(?,?)", p.Before, p.LastID)
	}
	return q.Order("m.created_at DESC,m.id DESC").Limit(p.Limit)
}

// Inboxes 本人约束和精确保留边界始终叠加在用户过滤条件外。
func (s *Store) Inboxes(ctx context.Context, a biz.Actor, p biz.Page) ([]*biz.InboxMessage, error) {
	return read(ctx, s, a.TenantID, func(ctx context.Context, tx *gorm.DB) ([]*biz.InboxMessage, error) {
		q := tx.Table("inbox_message AS m").Select(inboxFields).
			Where("m.tenant_id=? AND m.user_id=? AND m.deleted_at IS NULL", a.TenantID, a.UserID)
		q, err := filtered(q, p.Filter, map[string]db.FilterColumn{
			"category":    categoryColumn("m.category"),
			"read":        {Name: "(m.read_at IS NOT NULL)", Kind: db.ColBool},
			"create_time": {Name: "m.created_at", Kind: db.ColTime},
		})
		if err != nil {
			return nil, err
		}
		var rows []inboxRow
		if err := page(q, p, s.now()).Scan(&rows).Error; err != nil {
			return nil, err
		}
		out := make([]*biz.InboxMessage, 0, len(rows))
		for i := range rows {
			msg, err := s.decodeInbox(ctx, a.TenantID, rows[i])
			if err != nil {
				return nil, err
			}
			out = append(out, msg)
		}
		return out, nil
	})
}

// InboxSlot 固定顺序锁住租户和用户的秒窗口，任一额度不足则两者都不占用。
func (s *Store) InboxSlot(ctx context.Context, t, user uuid.UUID, now time.Time) (time.Time, error) {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return time.Time{}, err
	}
	window := now.Truncate(time.Second)
	for _, limit := range []struct {
		dim string
		id  uuid.UUID
		max int64
	}{{"tenant", t, 100}, {"user", user, 20}} {
		err := tx.Exec(`INSERT INTO notify_inbox_budget
 (id,tenant_id,dimension,subject_id,window_start,used,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,0,?,?,?,?) ON CONFLICT (tenant_id,dimension,subject_id,window_start) DO NOTHING`,
			s.ids.New(), t, limit.dim, limit.id, window, now, now, system, system).Error
		if err != nil {
			return time.Time{}, err
		}
		var used int64
		err = one(tx.Raw(`SELECT used FROM notify_inbox_budget
 WHERE tenant_id=? AND dimension=? AND subject_id=? AND window_start=? FOR UPDATE`,
			t, limit.dim, limit.id, window), &used)
		if err != nil {
			return time.Time{}, err
		}
		if used >= limit.max {
			return window.Add(time.Second), nil
		}
	}
	result := tx.Exec(`UPDATE notify_inbox_budget SET used=used+1,updated_at=?
 WHERE tenant_id=? AND window_start=? AND
 ((dimension='tenant' AND subject_id=?) OR (dimension='user' AND subject_id=?))`, now, t, window, t, user)
	if result.Error != nil {
		return time.Time{}, result.Error
	}
	if result.RowsAffected != 2 {
		return time.Time{}, biz.ErrConflict
	}
	return time.Time{}, nil
}

// InsertInbox 原子登记跨月唯一键与本人消息密文。冲突时禁止恢复旧正文。
func (s *Store) InsertInbox(ctx context.Context, t uuid.UUID, m *biz.InboxMessage) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	cipher, version, err := s.encrypt(ctx, aad(t, m.ID, "inbox_message", "content"), m)
	if err != nil {
		return err
	}
	err = changed(tx.Exec(`INSERT INTO inbox_identity
 (id,tenant_id,user_id,dispatch_id,inbox_id,inbox_at,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING`,
		s.ids.New(), t, m.UserID, m.DispatchID, m.ID, m.CreatedAt, m.CreatedAt, m.UpdatedAt, system, system))
	if err != nil {
		return err
	}
	return tx.Exec(`INSERT INTO inbox_message
 (id,tenant_id,user_id,dispatch_id,category,revision,content_cipher,key_version,created_at,
 updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
		m.ID, t, m.UserID, m.DispatchID, m.Category, m.Revision, cipher, version, m.CreatedAt,
		m.UpdatedAt, system, system).Error
}

// SaveInbox 首次标读保持正文；删除在同一写入中清空密文。
func (s *Store) SaveInbox(ctx context.Context, a biz.Actor, m *biz.InboxMessage) error {
	tx, err := s.tx(ctx, a.TenantID)
	if err != nil {
		return err
	}
	return changed(tx.Exec(`UPDATE inbox_message SET revision=?,read_at=?,deleted_at=?,updated_at=?,updated_by=?,
 content_cipher=CASE WHEN ? THEN NULL ELSE content_cipher END
 WHERE tenant_id=? AND user_id=? AND id=? AND created_at=? AND revision=? AND deleted_at IS NULL`,
		m.Revision, nullable(m.ReadAt), nullable(m.DeletedAt), m.UpdatedAt, a.UserID.
			String(), !m.DeletedAt.IsZero(),
		a.TenantID, a.UserID, m.ID, m.CreatedAt, m.Revision-1))
}

// Unread 直接按月分区的本人未读索引计算。
func (s *Store) Unread(ctx context.Context, a biz.Actor, now time.Time) (int32, error) {
	return read(ctx, s, a.TenantID, func(_ context.Context, tx *gorm.DB) (int32, error) {
		var total int32
		err := one(tx.Raw(`SELECT count(*) FROM inbox_message WHERE tenant_id=? AND user_id=?
 AND created_at>=? AND created_at<=? AND deleted_at IS NULL AND read_at IS NULL`,
			a.TenantID, a.UserID, now.Add(-retention), now), &total)
		return total, err
	})
}

// ProbeInbox 以真实租户执行一次写入与读取，主动回滚全部探测记录。
func (s *Store) ProbeInbox(ctx context.Context, a biz.Actor) error {
	if _, ok := s.pool.Tx(ctx); ok {
		return biz.ErrIntegrity
	}
	rollback := errors.New("notify: 站内信探测成功，回滚")
	now := s.now()
	m := &biz.InboxMessage{
		ID: s.ids.New(), UserID: a.UserID, DispatchID: s.ids.New(), Category: biz.CategoryRule,
		Title: "probe", Body: "probe", Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	err := s.pool.InTx(db.WithTenant(ctx, a.TenantID.String()), func(ctx context.Context) error {
		if err := s.InsertInbox(ctx, a.TenantID, m); err != nil {
			return err
		}
		stored, err := s.Inbox(ctx, a, m.ID, false)
		if err != nil {
			return err
		}
		if stored.Title != m.Title || stored.Body != m.Body {
			return biz.ErrIntegrity
		}
		return rollback
	})
	if errors.Is(err, rollback) {
		return nil
	}
	return db.MapError(err)
}
