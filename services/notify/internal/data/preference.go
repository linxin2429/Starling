package data

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// Preference 首次读取使用明确的初始版本，禁止将缺失行当成已验证地址。
func (s *Store) Preference(ctx context.Context, a biz.Actor) (*biz.Preference, error) {
	return read(ctx, s, a.TenantID, func(ctx context.Context, tx *gorm.DB) (*biz.Preference, error) {
		var row encrypted
		q := "SELECT id,preference_cipher AS cipher FROM notify_preference WHERE tenant_id=? AND user_id=?"
		err := one(tx.Raw(q,
			a.TenantID, a.UserID), &row)
		if errors.Is(err, biz.ErrNotFound) {
			return &biz.Preference{UserID: a.UserID, Revision: 1}, nil
		}
		if err != nil {
			return nil, err
		}
		return unpack[biz.Preference](ctx, s, a.TenantID, "notify_preference", "preference", row)
	})
}

// SavePreference 仅允许当前主体条件创建或按版本交换更新。验证状态从证明表即时获得。
func (s *Store) SavePreference(ctx context.Context, a biz.Actor, p *biz.Preference, previous int64) error {
	t := a.TenantID
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if p.UserID != a.UserID || previous+1 != p.Revision {
		return biz.ErrConflict
	}
	if err := s.bump(ctx, tx, t); err != nil {
		return err
	}
	if err := s.register(tx, t); err != nil {
		return err
	}
	body := *p
	body.EmailVerified = false
	body.PhoneVerified = false
	who := p.UserID.String()
	cipher, version, err := s.encrypt(ctx, aad(t, p.UserID, "notify_preference", "preference"), body)
	if err != nil {
		return err
	}
	if previous == 1 {
		return changed(tx.Exec(`INSERT INTO notify_preference
 (id,tenant_id,user_id,revision,preference_cipher,key_version,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,user_id) DO NOTHING`, p.UserID, t, p.UserID,
			p.Revision, cipher, version, p.CreatedAt, p.UpdatedAt, who, who))
	}
	return changed(tx.Exec(`UPDATE notify_preference SET preference_cipher=?,key_version=?,revision=?,
 updated_at=?,updated_by=? WHERE tenant_id=? AND user_id=? AND revision=?`, cipher, version,
		p.Revision, p.UpdatedAt, who, t, a.UserID, previous))
}
