package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

const proofFields = `SELECT id,proof_cipher,challenge_hmac,invalidated_at FROM notify_verification WHERE tenant_id=?`

func (s *Store) loadProof(ctx context.Context, t uuid.UUID, q *gorm.DB) (*biz.Challenge, error) {
	var row struct {
		ID                         uuid.UUID
		ProofCipher, ChallengeHMAC []byte
		InvalidatedAt              time.Time
	}
	if err := one(q, &row); err != nil {
		return nil, err
	}
	c, err := unpack[biz.Challenge](ctx, s, t, "notify_verification", "proof", encrypted{row.ID, row.ProofCipher})
	if err != nil {
		return nil, err
	}
	c.InvalidatedAt = row.InvalidatedAt.UTC()
	c.CodeHash = row.ChallengeHMAC
	return c, nil
}

// Challenge 按当前租户查单一挑战；核验事务内取排他锁，保证失败计数与成功清除原子化。
func (s *Store) Challenge(ctx context.Context, t, id uuid.UUID, locked bool) (*biz.Challenge, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Challenge, error) {
		return s.loadProof(ctx, t, tx.Raw(lock(proofFields+" AND id=?", locked), t, id))
	})
}

// Proof 仅返回本人的有效持有证明，使用前仍需强复核 IAM。
func (s *Store) Proof(ctx context.Context, a biz.Actor, field string) (*biz.Challenge, error) {
	return read(ctx, s, a.TenantID, func(ctx context.Context, tx *gorm.DB) (*biz.Challenge, error) {
		return s.loadProof(ctx, a.TenantID, tx.Raw(proofFields+`
 AND user_id=? AND address_kind=? AND verified_at IS NOT NULL AND invalidated_at IS NULL`,
			a.TenantID, a.UserID, field))
	})
}

// InvalidateContact 新候选或停用使旧挑战与旧证明同步失效。
func (s *Store) InvalidateContact(ctx context.Context, t, id uuid.UUID) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	now := s.now()
	return tx.Exec(`UPDATE notify_verification SET invalidated_at=?,challenge_hmac=NULL,updated_at=?,updated_by=?
 WHERE tenant_id=? AND contact_id=? AND invalidated_at IS NULL`, now, now, actor(ctx), t, id).Error
}

func (s *Store) rateCheck(tx *gorm.DB, t uuid.UUID, c *biz.Challenge, who string) error {
	var count struct{ Recent, Daily int64 }
	now := c.CreatedAt
	v := monthOf(now)
	err := one(tx.Raw(`SELECT count(*) FILTER (WHERE created_at>?) AS recent,count(*) AS daily
 FROM notify_verification WHERE tenant_id=? AND (address_hmac=? OR address_hmac=?) AND created_at>?`,
		now.Add(-10*time.Minute), t, s.blind(t, "verification", v, c.AddressHash), s.blind(t,
			"verification", v-1, c.AddressHash), now.Add(-24*time.Hour)), &count)
	if err != nil {
		return err
	}
	if count.Recent != 0 || count.Daily >= 3 {
		return biz.ErrRate
	}
	return tx.Exec(`UPDATE notify_verification SET invalidated_at=?,challenge_hmac=NULL,updated_at=?,updated_by=?
 WHERE tenant_id=? AND address_kind=? AND (user_id=? OR contact_id=?) AND challenge_hmac IS NOT NULL`,
		now, now, who, t, c.Field, c.UserID, c.ContactID).Error
}

// SaveChallenge 控制行串行化同一租户的创建与退订。密文中不再保留可作废的口令校验值。
func (s *Store) SaveChallenge(ctx context.Context, t uuid.UUID, c *biz.Challenge, create bool) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if err := s.bump(ctx, tx, t); err != nil {
		return err
	}
	proof := *c
	proof.CodeHash = nil
	cipher, version, err := s.encrypt(ctx, aad(t, c.ID, "notify_verification", "proof"), proof)
	if err != nil {
		return err
	}
	now, who := s.now(), actor(ctx)
	if create {
		if err := s.rateCheck(tx, t, c, who); err != nil {
			return err
		}
		err = tx.Exec(`INSERT INTO notify_verification
 (id,tenant_id,user_id,contact_id,address_kind,fingerprint_version,address_hmac,challenge_hmac,expires_at,failed_count,
 proof_cipher,key_version,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,0,?,?,?,?,?,?)`, c.ID, t, nullable(c.UserID),
			nullable(c.ContactID), c.Field, monthOf(c.CreatedAt), s.blind(t, "verification",
				monthOf(c.CreatedAt), c.AddressHash),
			c.CodeHash, c.ExpiresAt, cipher, version, c.CreatedAt, now, who, who).Error
		if err != nil {
			return err
		}
		return s.schedule(tx, t, "expire", c.ID, c.ExpiresAt)
	}
	if c.UserID != uuid.Nil && !c.VerifiedAt.IsZero() {
		err = tx.Exec(`UPDATE notify_verification SET invalidated_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND user_id=? AND address_kind=? AND id<>? AND verified_at IS NOT NULL
 AND invalidated_at IS NULL`, now, now, who, t, c.UserID, c.Field, c.ID).Error
		if err != nil {
			return err
		}
	}
	return changed(tx.Exec(`UPDATE notify_verification SET proof_cipher=?,key_version=?,failed_count=?,
 challenge_hmac=?,verified_at=?,invalidated_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND challenge_hmac IS NOT NULL`,
		cipher, version, c.Failures, c.CodeHash, nullable(c.VerifiedAt), nullable(c.InvalidatedAt),
		now, who, t, c.ID))
}

// Probe 仅返回独立测试记录，由业务层校验发起人。
func (s *Store) Probe(ctx context.Context, t, id uuid.UUID) (*biz.Probe, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Probe, error) {
		var row encrypted
		if err := one(tx.
			Raw("SELECT id,test_cipher AS cipher FROM channel_test WHERE tenant_id=? AND id=?", t, id),
			&row); err != nil {
			return nil, err
		}
		return unpack[biz.Probe](ctx, s, t, "channel_test", "test", row)
	})
}

// SaveProbe 结果只能从未决转为确定，重复结算不得改变固定的候选身份。
func (s *Store) SaveProbe(ctx context.Context, t uuid.UUID, p *biz.Probe) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	cipher, version, err := s.encrypt(ctx, aad(t, p.ID, "channel_test", "test"), p)
	if err != nil {
		return err
	}
	return changed(tx.Exec(`INSERT INTO channel_test
 (id,tenant_id,channel_revision_id,actor_id,config_digest,credential_version,policy_version,result,
 test_cipher,key_version,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (id) DO UPDATE SET result=EXCLUDED.result,
 test_cipher=EXCLUDED.test_cipher,key_version=EXCLUDED.key_version,updated_at=EXCLUDED.updated_at,
 updated_by=EXCLUDED.updated_by WHERE channel_test.tenant_id=EXCLUDED.tenant_id
 AND channel_test.config_digest=EXCLUDED.config_digest AND channel_test.result='INCONCLUSIVE'`,
		p.ID, t, p.RevisionID, p.ActorID, p.Digest, p.CredentialRevision, p.PolicyRevision,
		p.Result, cipher, version,
		p.CreatedAt, p.UpdatedAt, p.ActorID.String(), actor(ctx)))
}
