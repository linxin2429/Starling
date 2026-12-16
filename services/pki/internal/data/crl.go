package data

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"math/big"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

const maxRevoked = 50000

// RevocationList 在指定 CA 的行锁下生成全量 CRL，提交签名编号与审计后才返回。
func (s *Store) RevocationList(ctx context.Context, issuer uuid.UUID) (*biz.CRL, error) {
	signer, err := s.crlSigner(ctx, issuer)
	if err != nil {
		return nil, err
	}
	var crl *biz.CRL
	err = s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		tx, ok := s.platform.Tx(ctx)
		if !ok {
			return db.ErrTenantRequired
		}
		var ca caRow
		err := tx.Table("pki_ca").Select("crl_number, fingerprint, expire_time").Where("id = ?", issuer).
			Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate}).Take(&ca).Error
		if err != nil {
			return err
		}
		now := s.clock.Now().UTC().Truncate(time.Second)
		if !ca.ExpireTime.After(now) || ca.Fingerprint != signer.ca.Fingerprint {
			return biz.ErrIssuer
		}
		signer.ca.CRLNumber = ca.CRLNumber
		entries, err := revocations(tx, issuer)
		if err != nil {
			return err
		}
		crl, err = signer.signList(entries, now)
		if err != nil {
			return err
		}
		change := tx.Table("pki_ca").Where("id = ? AND crl_number = ?", issuer, ca.CRLNumber).Updates(map[string]any{
			"crl_number": gorm.Expr("crl_number + 1"), "updated_at": now, "updated_by": "system:connector",
		})
		if change.Error != nil {
			return change.Error
		}
		if change.RowsAffected != 1 {
			return biz.ErrConflict
		}
		return platformAudit(ctx, tx, s.audit, "crl_signed", issuer, "", crl.Number)
	})
	if err != nil {
		return nil, db.MapError(err)
	}
	return crl, nil
}

type revocation struct {
	SerialNumber string
	RevokedAt    time.Time
}

func revocations(tx *gorm.DB, issuer uuid.UUID) ([]x509.RevocationListEntry, error) {
	var rows []revocation
	err := tx.Table("device_certificate").Select("serial_number, revoked_at").
		Where("issuer_id = ? AND revoked_at IS NOT NULL", issuer).Order("revoked_at, serial_number").
		Limit(maxRevoked + 1).Find(&rows).Error
	if err != nil {
		return nil, db.MapError(err)
	}
	return entriesFor(rows)
}

func entriesFor(rows []revocation) ([]x509.RevocationListEntry, error) {
	if len(rows) > maxRevoked {
		return nil, errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "吊销记录超过全量列表容量")
	}
	entries := make([]x509.RevocationListEntry, 0, len(rows))
	for _, row := range rows {
		n, ok := new(big.Int).SetString(row.SerialNumber, 16)
		if !ok || n.Sign() <= 0 {
			return nil, biz.ErrUnavailable
		}
		entries = append(entries, x509.RevocationListEntry{SerialNumber: n, RevocationTime: row.RevokedAt.UTC()})
	}
	return entries, nil
}

func (s *signer) signList(entries []x509.RevocationListEntry, now time.Time) (*biz.CRL, error) {
	next := now.Add(time.Hour)
	if next.After(s.cert.NotAfter) {
		next = s.cert.NotAfter
	}
	crl := &biz.CRL{Number: s.ca.CRLNumber + 1, ThisUpdate: now, NextUpdate: next}
	if crl.Number <= 0 || !next.After(now) {
		return nil, biz.ErrUnavailable
	}
	tpl := &x509.RevocationList{
		Number: big.NewInt(crl.Number), ThisUpdate: now, NextUpdate: next, RevokedCertificateEntries: entries,
	}
	der, err := x509.CreateRevocationList(rand.Reader, tpl, s.cert, s.key)
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	crl.DER = der
	return crl, nil
}

// crlSigner 在平台事务前解封，避免持有行锁访问外部 KMS（PG-43）。
// 对应代次的公开链不可变，拿到行锁后仍会重新核对指纹、有效期和序号。
func (s *Store) crlSigner(ctx context.Context, issuer uuid.UUID) (*signer, error) {
	var ca caRow
	err := s.pool.Conn(ctx).Table("pki_ca").Select(caColumns).Where("id = ?", issuer).Take(&ca).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, biz.ErrIssuer
	}
	if err != nil {
		return nil, db.MapError(err)
	}
	now := s.clock.Now().UTC()
	if !ca.ExpireTime.After(now) {
		return nil, biz.ErrIssuer
	}
	signer, err := ca.open(ctx, s.kms, s.clock, now, s.checkCA)
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	return signer, nil
}
