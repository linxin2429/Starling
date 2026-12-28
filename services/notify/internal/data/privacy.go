package data

import (
	"context"
	"crypto/hmac"
	"encoding/binary"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

const rotationInterval = 30 * 24 * time.Hour

var errPrivacyKey = errors.New("notify: 指纹密钥与当前已激活代次不匹配")

type privacyRecord struct {
	ID                   uuid.UUID
	Revision             uint64
	SeedCipher, Verifier []byte
}

// LoadPrivacyKey 在启动时校验密钥代次。首次派生种子后以平台租户信封保护，
// 更换激活密钥须出示上一把密钥，保持已冻结的授权、审批和原始请求摘要有效。
func (s *Store) LoadPrivacyKey(ctx context.Context, current, previous string) ([]byte, error) {
	if len(current) < crypto.KeySize || current == previous || previous != "" && len(previous) < crypto.KeySize {
		return nil, errPrivacyKey
	}
	tenant := uuid.MustParse(audit.PlatformTenantID)
	seed, err := read(ctx, s, tenant, func(ctx context.Context, tx *gorm.DB) ([]byte, error) {
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?,2))", tenant.
			String()).Error; err != nil {
			return nil, err
		}
		var r privacyRecord
		err := one(tx.
			Raw("SELECT id,revision,seed_cipher,verifier FROM notify_privacy WHERE tenant_id=? FOR UPDATE", tenant), &r)
		if errors.Is(err, biz.ErrNotFound) && previous == "" {
			r.ID = s.ids.New()
			salt := crypto.GenerateKey()
			defer clear(salt)
			seed := crypto.HMACSHA256([]byte(current), []byte("notify/root/v1"), salt)
			return seed, s.activate(ctx, tx, tenant, r, seed, current)
		}
		if err != nil {
			return nil, err
		}
		var seed []byte
		if err := s.decrypt(ctx, aad(tenant, r.ID, "notify_privacy", "seed"), r.SeedCipher, &seed); err != nil {
			return nil, err
		}
		if len(seed) != crypto.KeySize {
			return nil, biz.ErrIntegrity
		}
		if hmac.Equal(verification(current, r, seed), r.Verifier) {
			return seed, nil
		}
		if previous == "" || !hmac.Equal(verification(previous, r, seed), r.Verifier) {
			clear(seed)
			return nil, errPrivacyKey
		}
		return seed, s.activate(ctx, tx, tenant, r, seed, current)
	})
	if err != nil {
		return nil, err
	}
	s.privacy = crypto.HMACSHA256(seed, []byte("notify/blind/v1"))
	return seed, nil
}

func verification(key string, r privacyRecord, seed []byte) []byte {
	return crypto.HMACSHA256([]byte(key), []byte("notify/activate/v1"), r.ID[:],
		binary.BigEndian.AppendUint64(nil, r.Revision), seed)
}

func (s *Store) activate(ctx context.Context, tx *gorm.DB, t uuid.UUID, r privacyRecord,
	seed []byte, key string,
) error {
	r.Revision++
	sealed, version, err := s.encrypt(ctx, aad(t, r.ID, "notify_privacy", "seed"), seed)
	if err != nil {
		return err
	}
	now := s.now()
	err = changed(tx.Exec(`INSERT INTO notify_privacy
 (id,tenant_id,revision,seed_cipher,verifier,key_version,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
 revision=EXCLUDED.revision,seed_cipher=EXCLUDED.seed_cipher,verifier=EXCLUDED.verifier,
 key_version=EXCLUDED.key_version,updated_at=EXCLUDED.updated_at,updated_by=EXCLUDED.updated_by
 WHERE notify_privacy.tenant_id=EXCLUDED.tenant_id AND notify_privacy.revision+1=EXCLUDED.revision`,
		r.ID, t, r.Revision, sealed, verification(key, r, seed), version, now, now, system, system))
	if err != nil {
		return err
	}
	who := audit.SystemActor("notify")
	return s.auditor.Record(ctx, tx, audit.Entry{
		TenantID: t.String(), Entity: "privacy", Action: "activate",
		Actor: &who, ResourceType: "notify.iot/Privacy", ResourceName: "notificationKeys/" + r.ID.String(),
	})
}

// monthOf 使用连续月份编号，跨年读取过去 24 小时的限额时只需再读取前一个版本。
func monthOf(at time.Time) int64 {
	y, m, _ := at.UTC().Date()
	return int64(y)*12 + int64(m)
}

// blind 从用途隔离的代号派生数据库可检索指纹。代号本身只保留在按行保护的密文中。
func (s *Store) blind(t uuid.UUID, purpose string, version int64, alias []byte) []byte {
	if len(s.privacy) != crypto.KeySize || len(alias) != crypto.KeySize || version <= 0 {
		return nil
	}
	key := crypto.HMACSHA256(s.privacy, t[:], binary.BigEndian.AppendUint64(nil, uint64(version)), []byte(purpose))
	defer clear(key)
	return crypto.HMACSHA256(key, alias)
}
