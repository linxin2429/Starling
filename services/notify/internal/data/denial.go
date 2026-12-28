package data

import (
	"context"
	"crypto/hmac"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type fingerprints struct {
	version       int64
	current, next []byte
}

func (s *Store) pair(t uuid.UUID, kind string, v int64, alias []byte) fingerprints {
	use := "denial/" + kind
	return fingerprints{version: v, current: s.blind(t, use, v, alias), next: s.blind(t, use, v+1, alias)}
}

// 读者与修改者共享租户代次锁。轮换未结束时同一目的可能处于本代或下一代，查询同时覆盖两者。
func (s *Store) denialID(tx *gorm.DB, t uuid.UUID, d biz.Denial) (uuid.UUID, fingerprints, error) {
	var version int64
	if err := one(tx.Raw("SELECT fingerprint_version FROM notify_control WHERE tenant_id=? FOR SHARE",
		t), &version); err != nil {
		return uuid.Nil, fingerprints{}, err
	}
	fp := s.pair(t, d.Kind, version, d.AddressHash)
	if fp.current == nil || fp.next == nil {
		return uuid.Nil, fp, biz.ErrIntegrity
	}
	var ids []uuid.UUID
	err := tx.Raw(`SELECT id FROM notify_denial WHERE tenant_id=? AND channel_kind=?
 AND (address_hmac=? OR address_hmac=?) AND revoked_at IS NULL LIMIT 2`, t, d.Kind,
		fp.current, fp.next).Scan(&ids).Error
	if err != nil || len(ids) == 0 {
		return uuid.Nil, fp, err
	}
	if len(ids) != 1 {
		return uuid.Nil, fp, biz.ErrIntegrity
	}
	return ids[0], fp, nil
}

// Denied 拒收规则按渠道族共享，不能用另一个同地址联系人绕过。
func (s *Store) Denied(ctx context.Context, t uuid.UUID, kind string, destination []byte) (bool, error) {
	return read(ctx, s, t, func(_ context.Context, tx *gorm.DB) (bool, error) {
		id, _, err := s.denialID(tx, t, biz.Denial{Kind: kind, AddressHash: destination})
		return id != uuid.Nil, err
	})
}

// Deny 以目的指纹为共享拒收闸，按持有人独立记账，不能以其他主体核验成功旁路。
func (s *Store) Deny(ctx context.Context, t uuid.UUID, d biz.Denial) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if err := s.bump(ctx, tx, t); err != nil {
		return err
	}
	id, fp, err := s.denialID(tx, t, d)
	if err != nil {
		return err
	}
	who, now := actor(ctx), s.now()
	if !d.VerifiedAt.IsZero() {
		if id == uuid.Nil {
			return nil
		}
		return releaseDenial(tx, t, id, d, who, now)
	}
	if id == uuid.Nil {
		id = s.ids.New()
		sealed, version, err := s.encrypt(ctx, aad(t, id, "notify_denial", "address"), d.AddressHash)
		if err != nil {
			return err
		}
		err = tx.Exec(`INSERT INTO notify_denial
 (id,tenant_id,channel_kind,address_hmac,next_hmac,fingerprint_version,address_cipher,key_version,
 created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, id, t, d.Kind, fp.current, fp.next, fp.version, sealed, version,
			now, now, who, who).Error
		if err != nil {
			return err
		}
	}
	return tx.Exec(`INSERT INTO notify_denial_source
 (id,tenant_id,denial_id,owner_id,external,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,denial_id,owner_id,external) WHERE revoked_at IS NULL
 DO UPDATE SET updated_at=EXCLUDED.updated_at,updated_by=EXCLUDED.updated_by`,
		s.ids.New(), t, id, d.OwnerID, d.External, now, now, who, who).Error
}

func releaseDenial(tx *gorm.DB, t, id uuid.UUID, d biz.Denial, who string, now time.Time) error {
	var active struct {
		ID        uuid.UUID
		UpdatedAt time.Time
	}
	err := one(tx.Raw(`SELECT id,updated_at FROM notify_denial_source
 WHERE tenant_id=? AND denial_id=? AND owner_id=? AND external=? AND revoked_at IS NULL FOR UPDATE`,
		t, id, d.OwnerID, d.External), &active)
	if errors.Is(err, biz.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !d.VerifiedAt.After(active.UpdatedAt) {
		return biz.ErrUnverified
	}
	if err := changed(tx.Exec(`UPDATE notify_denial_source SET revoked_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND revoked_at IS NULL`, now, now, who, t, active.ID)); err != nil {
		return err
	}
	return tx.Exec(`UPDATE notify_denial SET revoked_at=?,address_cipher=NULL,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND revoked_at IS NULL AND NOT EXISTS
 (SELECT 1 FROM notify_denial_source WHERE tenant_id=? AND denial_id=? AND revoked_at IS NULL)`,
		now, now, who, t, id, t, id).Error
}

type denialRow struct {
	ID                                   uuid.UUID
	ChannelKind                          string
	AddressCipher, AddressHMAC, NextHMAC []byte
}

// 每页持有本租户控制行直到旧、新指纹同时验证完成，然后在原行上推进。
// 已完成的行进入下一代，旧读者仍可通过双读找到它；所有行完成后才切换控制行。
func (s *Store) rotateDenials(ctx context.Context, t uuid.UUID) error {
	for {
		more, err := read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (bool, error) {
			return s.rotatePage(ctx, tx, t)
		})
		if !more || err != nil {
			return err
		}
	}
}

func (s *Store) rotatePage(ctx context.Context, tx *gorm.DB, t uuid.UUID) (bool, error) {
	var v int64
	now := s.now()
	err := one(tx.Raw(`SELECT fingerprint_version FROM notify_control
 WHERE tenant_id=? AND renew_at<=? FOR UPDATE`, t, now), &v)
	if errors.Is(err, biz.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var rows []denialRow
	err = tx.Raw(`SELECT id,channel_kind,address_cipher,address_hmac,next_hmac
 FROM notify_denial WHERE tenant_id=? AND revoked_at IS NULL AND fingerprint_version=?
 ORDER BY id LIMIT ? FOR UPDATE`, t, v, inspectPage).Scan(&rows).Error
	if err != nil {
		return false, err
	}
	for i := range rows {
		if err := s.advanceDenial(ctx, tx, t, v, &rows[i]); err != nil {
			return false, err
		}
	}
	if len(rows) == inspectPage {
		return true, nil
	}
	err = changed(tx.
		Exec(`UPDATE notify_control SET fingerprint_version=?,renew_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND fingerprint_version=? AND NOT EXISTS
 (SELECT 1 FROM notify_denial WHERE tenant_id=? AND revoked_at IS NULL AND fingerprint_version<>?)`,
			v+1, now.Add(rotationInterval), now, system, t, v, t, v+1))
	if err != nil {
		return false, err
	}
	who := audit.SystemActor("notify-reconcile")
	return false, s.auditor.Record(ctx, tx, audit.Entry{
		TenantID: t.String(), Entity: "privacy", Action: "rotate", Actor: &who,
		ResourceType: "notify.iot/Privacy", ResourceName: "notificationKeys/" + t.String(),
	})
}

func (s *Store) advanceDenial(ctx context.Context, tx *gorm.DB, t uuid.UUID, v int64, r *denialRow) error {
	var alias []byte
	if err := s.decrypt(ctx, aad(t, r.ID, "notify_denial", "address"), r.AddressCipher, &alias); err != nil {
		return err
	}
	defer clear(alias)
	old := s.pair(t, r.ChannelKind, v, alias)
	next := s.pair(t, r.ChannelKind, v+1, alias)
	if !hmac.Equal(old.current, r.AddressHMAC) || !hmac.Equal(next.current, r.NextHMAC) {
		return biz.ErrIntegrity
	}
	return changed(tx.Exec(`UPDATE notify_denial
 SET address_hmac=?,next_hmac=?,fingerprint_version=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND revoked_at IS NULL AND fingerprint_version=?`,
		next.current, next.next, next.version, s.now(), system, t, r.ID, v))
}
