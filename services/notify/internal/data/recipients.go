package data

import (
	"context"
	"maps"
	"slices"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// RecipientsForPlan 按一次请求读取所需字段。最多 500 个目的，未命中证明等同未核验。
// 代次行锁稳定本轮本地投影，返回后才并行核验个人授权，提交前再次比较一致性代次。
func (s *Store) RecipientsForPlan(ctx context.Context, t uuid.UUID,
	lookups []biz.RecipientLookup,
) ([]biz.LocalRecipient, error) {
	if len(lookups) == 0 || len(lookups) > 500 {
		return nil, biz.ErrSelector
	}
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) ([]biz.LocalRecipient, error) {
		var version int64
		q := tx.Raw("SELECT fingerprint_version FROM notify_control WHERE tenant_id=? FOR SHARE", t)
		if err := one(q, &version); err != nil {
			return nil, err
		}
		rows := make([]biz.LocalRecipient, len(lookups))
		if err := s.planPreferences(ctx, tx, t, lookups, rows); err != nil {
			return nil, err
		}
		if err := s.planProofs(ctx, tx, t, lookups, rows); err != nil {
			return nil, err
		}
		if err := s.planDenials(tx, t, version, lookups, rows); err != nil {
			return nil, err
		}
		return rows, nil
	})
}

func (s *Store) planPreferences(ctx context.Context, tx *gorm.DB, t uuid.UUID,
	lookups []biz.RecipientLookup, rows []biz.LocalRecipient,
) error {
	byUser := make(map[uuid.UUID]*biz.Preference)
	for _, q := range lookups {
		if q.UserID != uuid.Nil {
			byUser[q.UserID] = &biz.Preference{UserID: q.UserID, Revision: 1}
		}
	}
	if len(byUser) == 0 {
		return nil
	}
	var prefs []encrypted
	err := tx.Raw(`SELECT id,preference_cipher AS cipher FROM notify_preference WHERE tenant_id=? AND user_id IN ?
 LIMIT 501`, t, slices.Collect(maps.Keys(byUser))).Scan(&prefs).Error
	if err != nil {
		return err
	}
	for _, row := range prefs {
		p, err := unpack[biz.Preference](ctx, s, t, "notify_preference", "preference", row)
		if err != nil {
			return err
		}
		if p.UserID != row.ID || byUser[row.ID] == nil {
			return biz.ErrIntegrity
		}
		byUser[row.ID] = p
	}
	for i, q := range lookups {
		rows[i].Preference = byUser[q.UserID]
	}
	return nil
}

func proofOwners(lookups []biz.RecipientLookup, field string) map[uuid.UUID][]int {
	owners := make(map[uuid.UUID][]int)
	for i, q := range lookups {
		if q.UserID != uuid.Nil && q.Field == field {
			owners[q.UserID] = append(owners[q.UserID], i)
		}
	}
	return owners
}

func (s *Store) planProofs(ctx context.Context, tx *gorm.DB, t uuid.UUID,
	lookups []biz.RecipientLookup, rows []biz.LocalRecipient,
) error {
	for _, field := range []string{"EMAIL", "PHONE"} {
		owners := proofOwners(lookups, field)
		if len(owners) == 0 {
			continue
		}
		var proofs []encrypted
		err := tx.
			Raw(`SELECT id,proof_cipher AS cipher FROM notify_verification WHERE tenant_id=? AND address_kind=?
 AND user_id IN ? AND verified_at IS NOT NULL AND invalidated_at IS NULL LIMIT 501`,
				t, field, slices.Collect(maps.Keys(owners))).Scan(&proofs).Error
		if err != nil {
			return err
		}
		for _, row := range proofs {
			p, err := unpack[biz.Challenge](ctx, s, t, "notify_verification", "proof", row)
			if err != nil {
				return err
			}
			if p.Field != field || len(owners[p.UserID]) == 0 {
				return biz.ErrIntegrity
			}
			for _, i := range owners[p.UserID] {
				rows[i].Proof = p
			}
			delete(owners, p.UserID)
		}
	}
	return nil
}

func (s *Store) planDenials(tx *gorm.DB, t uuid.UUID, version int64,
	lookups []biz.RecipientLookup, rows []biz.LocalRecipient,
) error {
	byKind := make(map[string]map[string]int)
	for i, q := range lookups {
		if q.Field == "" {
			continue
		}
		fp := s.pair(t, q.Kind, version, q.AddressHash)
		if len(fp.current) == 0 || len(fp.next) == 0 {
			return biz.ErrIntegrity
		}
		if byKind[q.Kind] == nil {
			byKind[q.Kind] = make(map[string]int)
		}
		byKind[q.Kind][string(fp.current)] = i
		byKind[q.Kind][string(fp.next)] = i
	}
	for kind, index := range byKind {
		hashes := make([][]byte, 0, len(index))
		for v := range index {
			hashes = append(hashes, []byte(v))
		}
		var results []struct{ AddressHMAC []byte }
		err := tx.Raw(`SELECT address_hmac FROM notify_denial WHERE tenant_id=? AND channel_kind=?
 AND address_hmac IN ? AND revoked_at IS NULL LIMIT 501`, t, kind, hashes).Scan(&results).Error
		if err != nil {
			return err
		}
		for _, r := range results {
			i, ok := index[string(r.AddressHMAC)]
			if !ok || rows[i].Denied {
				return biz.ErrIntegrity
			}
			rows[i].Denied = true
		}
	}
	return nil
}
