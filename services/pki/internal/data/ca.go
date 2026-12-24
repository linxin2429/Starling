package data

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

// caRow 仅含中间 CA 的密封材料。签发时不加载根私钥。
type caRow struct {
	ID               uuid.UUID
	Generation       int64
	Active           bool
	Fingerprint      string
	ChainPEM         string `gorm:"column:chain_pem"`
	ExpireTime       time.Time
	PrivateKeyCipher []byte
	KeyVersion       uint32
	WrappedDEK       []byte `gorm:"column:wrapped_dek"`
	KEKVersion       uint32 `gorm:"column:kek_version"`
	CRLNumber        int64  `gorm:"column:crl_number"`
}

const caColumns = "id, generation, active, fingerprint, chain_pem, expire_time, private_key_cipher, " +
	"key_version, wrapped_dek, kek_version, crl_number"

type signer struct {
	ca   *caRow
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// CAGuard 在使用根 CA 或中间 CA 前检查部署环境禁止的证书。开发和测试可传 nil。
type CAGuard func(*x509.Certificate) error

func validateCA(c *x509.Certificate, now time.Time) bool {
	const usage = x509.KeyUsageCertSign | x509.KeyUsageCRLSign
	key, ok := c.PublicKey.(*ecdsa.PublicKey)
	return ok && key.Curve == elliptic.P256() && c.IsCA && c.BasicConstraintsValid && c.KeyUsage&usage == usage &&
		len(c.SubjectKeyId) > 0 && !now.Before(c.NotBefore) && now.Before(c.NotAfter) &&
		allowedSignature(c.SignatureAlgorithm)
}

func (r *caRow) verifyChain(now time.Time, guard CAGuard) (*x509.Certificate, error) {
	block, rest := pem.Decode([]byte(r.ChainPEM))
	if block == nil || block.Type != "CERTIFICATE" || fingerprint(block.Bytes) != r.Fingerprint {
		return nil, errBundle
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil || !validateCA(c, now) || !c.MaxPathLenZero || !c.NotAfter.Equal(r.ExpireTime) {
		return nil, errBundle
	}
	return verifyRoot(c, rest, now, guard)
}

func verifyRoot(c *x509.Certificate, rest []byte, now time.Time, guard CAGuard) (*x509.Certificate, error) {
	root, err := x509.ParseCertificate(singlePEM(rest, "CERTIFICATE"))
	if err != nil || !validateCA(root, now) || !bytes.Equal(root.RawSubject, root.RawIssuer) ||
		root.CheckSignatureFrom(root) != nil || c.NotAfter.After(root.NotAfter) || c.NotBefore.Before(root.NotBefore) {
		return nil, errBundle
	}
	if guard != nil {
		for _, cert := range []*x509.Certificate{root, c} {
			if err := guard(cert); err != nil {
				return nil, fmt.Errorf("pki: 签发链检查: %w", err)
			}
		}
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	chains, err := c.Verify(x509.VerifyOptions{
		Roots: roots, CurrentTime: now,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	})
	if err != nil || len(chains) == 0 || len(chains[0]) != 2 {
		return nil, errBundle
	}
	return c, nil
}

func (r *caRow) envelope(ctx context.Context, kms crypto.KMS, clk clock.Clock) (*crypto.Envelope, error) {
	v, err := kms.WrappedVersion(r.WrappedDEK)
	if err != nil || v != r.KEKVersion {
		return nil, errBundle
	}
	deks := crypto.NewMemoryDEKStore()
	if err := deks.Create(ctx, &crypto.WrappedDEK{
		TenantID: "platform", Version: r.KeyVersion,
		Wrapped: r.WrappedDEK, KEKVersion: r.KEKVersion,
	}); err != nil {
		return nil, fmt.Errorf("pki: 装载 DEK: %w", err)
	}
	return crypto.NewEnvelope(kms, deks, clk, crypto.DefaultEnvelopeConfig())
}

func (r *caRow) open(ctx context.Context, kms crypto.KMS, clk clock.Clock, now time.Time, guard CAGuard,
) (*signer, error) {
	cert, err := r.verifyChain(now, guard)
	if err != nil {
		return nil, err
	}
	env, err := r.envelope(ctx, kms, clk)
	if err != nil {
		return nil, err
	}
	aad := crypto.AAD{TenantID: "platform", Table: "pki_ca", Column: "private_key", RowID: r.ID.String()}
	der, err := env.Decrypt(ctx, aad, r.PrivateKeyCipher)
	if err != nil {
		return nil, fmt.Errorf("pki: 解封中间 CA: %w", err)
	}
	defer clear(der)
	k, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, errBundle
	}
	key, ok := k.(*ecdsa.PrivateKey)
	if !ok || !key.PublicKey.Equal(cert.PublicKey) {
		return nil, errBundle
	}
	return &signer{ca: r, cert: cert, key: key}, nil
}

func (s *Store) active(ctx context.Context, now time.Time) (*signer, error) {
	var r caRow
	err := s.pool.Conn(ctx).Table("pki_ca").Select(caColumns).Where("active").Take(&r).Error
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(db.MapError(err))
	}
	signer, err := r.open(ctx, s.kms, s.clock, now, s.checkCA)
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	return signer, nil
}

// ChainReady 只校验当前代的公开签发链。就绪探针不读取密封材料，KMS 故障时仍可核验和吊销。
func (s *Store) ChainReady(ctx context.Context) error {
	var ca caRow
	err := s.pool.Conn(ctx).Table("pki_ca").Select("fingerprint, chain_pem, expire_time").
		Where("active").Take(&ca).Error
	if err != nil {
		return biz.ErrUnavailable
	}
	if _, err := ca.verifyChain(s.clock.Now(), s.checkCA); err != nil {
		return biz.ErrUnavailable
	}
	return nil
}

// SignerReady 在校验当前代公开链的基础上解封中间 CA 私钥并核对公钥。只返回脱敏的依赖错误。
func (s *Store) SignerReady(ctx context.Context) error {
	if _, err := s.active(ctx, s.clock.Now()); err != nil {
		return biz.ErrUnavailable
	}
	return nil
}

// ImportCA 仅由持有专用导入权限的一次性作业调用，完整校验后才进入平台表事务。
func ImportCA(ctx context.Context, pool *db.DB, kms crypto.KMS, clk clock.Clock, path string, guard CAGuard) error {
	ca, err := loadBundle(path)
	if err != nil {
		return err
	}
	now := clk.Now().UTC()
	if _, err := ca.open(ctx, kms, clk, now, guard); err != nil {
		return fmt.Errorf("pki: 校验中间 CA: %w", err)
	}
	history, err := ca.refresh(ctx, pool, kms, clk, guard)
	if err != nil {
		return err
	}
	rec, _, err := newJournal(clk)
	if err != nil {
		return err
	}
	return db.MapError(pool.InTx(ctx, func(ctx context.Context) error {
		tx, ok := pool.Tx(ctx)
		if !ok {
			return db.ErrTenantRequired
		}
		if err := ca.install(tx, now); err != nil {
			return err
		}
		if err := ca.updateHistory(tx, history, now); err != nil {
			return err
		}
		return platformAudit(ctx, tx, rec, "imported", ca.ID, "pki-import", ca.Generation)
	}, db.TenantOptional()))
}

// install 以事务级咨询锁串行首次导入与切换。重导入只允许原签发者刷新密封材料，绝不重置 CRL 编号。
func (r *caRow) install(tx *gorm.DB, at time.Time) error {
	if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended('pki.import-ca', 0))").Error; err != nil {
		return err
	}
	var old caRow
	err := tx.Table("pki_ca").Select(caColumns).Where("active").Take(&old).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	if old.Generation > r.Generation || old.KEKVersion > r.KEKVersion {
		return biz.ErrConflict
	}
	values := map[string]any{
		"private_key_cipher": r.PrivateKeyCipher, "key_version": r.KeyVersion, "wrapped_dek": r.WrappedDEK,
		"kek_version": r.KEKVersion, "updated_at": at, "updated_by": "system:pki-import",
	}
	if old.Generation == r.Generation {
		if old.ID != r.ID || old.ChainPEM != r.ChainPEM || old.Fingerprint != r.Fingerprint ||
			r.KEKVersion < old.KEKVersion || r.KeyVersion < old.KeyVersion {
			return biz.ErrConflict
		}
		return tx.Table("pki_ca").Where("id = ?", r.ID).Updates(values).Error
	}
	if old.ID != uuid.Nil {
		err := tx.Table("pki_ca").Where("id = ?", old.ID).Updates(map[string]any{
			"active": false, "updated_at": at, "updated_by": "system:pki-import",
		}).Error
		if err != nil {
			return err
		}
	}
	values["id"], values["generation"], values["active"] = r.ID, r.Generation, true
	values["chain_pem"], values["fingerprint"], values["expire_time"] = r.ChainPEM, r.Fingerprint, r.ExpireTime
	values["created_at"], values["created_by"] = at, "system:pki-import"
	return tx.Table("pki_ca").Create(values).Error
}

// refresh 复用 iotctl 已重包裹的 DEK，逐代核对能否解开库中历史中间 CA，不依赖离线根密钥。
// 只在验密时选用历史链有效期内的时刻，已过期的 CA 永远不能经签发或 CRL 入口使用。
func (b *bundle) refresh(ctx context.Context, pool *db.DB, kms crypto.KMS, clk clock.Clock, guard CAGuard,
) ([]caRow, error) {
	var history []caRow
	err := pool.Conn(ctx).Table("pki_ca").Select(caColumns).
		Where("id <> ? AND kek_version < ?", b.ID, b.KEKVersion).Order("id").Find(&history).Error
	if err != nil {
		return nil, db.MapError(err)
	}
	for i := range history {
		row := &history[i]
		row.WrappedDEK = nil
		if b.deks.attach(row) != nil || row.KEKVersion != b.KEKVersion {
			return nil, errBundle
		}
		if _, err := row.open(ctx, kms, clk, row.ExpireTime.Add(-time.Second), guard); err != nil {
			return nil, fmt.Errorf("pki: 核对历史中间 CA 的 DEK: %w", err)
		}
	}
	return history, nil
}

// updateHistory 只更新包裹材料，不更改历史签发者的身份、状态和 CRL 编号。
func (b *bundle) updateHistory(tx *gorm.DB, history []caRow, at time.Time) error {
	for i := range history {
		row := &history[i]
		err := tx.Table("pki_ca").
			Where("id = ? AND key_version = ? AND private_key_cipher = ? AND kek_version < ?",
				row.ID, row.KeyVersion, row.PrivateKeyCipher, row.KEKVersion).
			Updates(map[string]any{
				"wrapped_dek": row.WrappedDEK, "kek_version": row.KEKVersion,
				"updated_at": at, "updated_by": "system:pki-import",
			}).Error
		if err != nil {
			return err
		}
	}
	var n int64
	if err := tx.Table("pki_ca").Where("kek_version < ?", b.KEKVersion).Count(&n).Error; err != nil {
		return err
	}
	if n != 0 {
		return biz.ErrConflict
	}
	return nil
}
