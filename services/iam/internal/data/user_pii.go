package data

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// PII 列在信封加密 AAD 与盲索引中的标识（设计第 8.3、14 节）。
const (
	piiTable       = "iam_user"
	piiEmail       = "email"
	piiPhone       = "phone"
	piiIndexLabel  = "iam-user-pii-v1"
	minPIIHMACSize = 32
)

// FieldCipher 是字段级信封加密（*crypto.Envelope 满足）。
type FieldCipher interface {
	Encrypt(ctx context.Context, aad crypto.AAD, plaintext []byte) ([]byte, uint32, error)
	Decrypt(ctx context.Context, aad crypto.AAD, ciphertext []byte) ([]byte, error)
}

// PIISealer 实现 biz.PIISealer：邮箱 / 手机号用租户 DEK 信封加密，AAD 绑定 {租户, iam_user, 列名, 用户 ID}；
// 盲索引为 HMAC-SHA256(pii.hmac_key, 标签 ‖ 租户 ID ‖ 列名 ‖ 值)（长度前缀编码，无歧义），密钥只用于盲索引。
type PIISealer struct {
	cipher  FieldCipher
	hmacKey []byte
}

var _ biz.PIISealer = (*PIISealer)(nil)

// NewPIISealer 创建 PII 加密端口；hmacKey 为 pii.hmac_key（≥ 32 字节，conf 已校验）。
func NewPIISealer(cipher FieldCipher, hmacKey []byte) (*PIISealer, error) {
	if cipher == nil || len(hmacKey) < minPIIHMACSize {
		return nil, errors.New("iam: PII 加密需要信封加密器与至少 32 字节的 pii.hmac_key")
	}
	return &PIISealer{cipher: cipher, hmacKey: hmacKey}, nil
}

func piiAAD(tenantID, userID uuid.UUID, column string) crypto.AAD {
	return crypto.AAD{TenantID: tenantID.String(), Table: piiTable, Column: column, RowID: userID.String()}
}

// Seal 实现 biz.PIISealer。必须在业务事务之外调用（可能经 KMS 为租户生成 DEK）。
func (s *PIISealer) Seal(ctx context.Context, tenantID, userID uuid.UUID, pii biz.UserPII) (biz.SealedPII, error) {
	var out biz.SealedPII
	for _, f := range []struct {
		column, value  string
		cipher, digest *[]byte
	}{
		{piiEmail, pii.Email, &out.EmailCipher, &out.EmailHMAC},
		{piiPhone, pii.Phone, &out.PhoneCipher, &out.PhoneHMAC},
	} {
		if f.value == "" {
			continue
		}
		ct, ver, err := s.cipher.Encrypt(ctx, piiAAD(tenantID, userID, f.column), []byte(f.value))
		if err != nil {
			return biz.SealedPII{}, fmt.Errorf("加密用户 %s: %w", f.column, err)
		}
		// 两列的 DEK 版本可能因并发轮换而不同，记录较旧的版本（重加密任务据此找出需要迁移的行）。
		if out.KeyVersion == 0 || ver < out.KeyVersion {
			out.KeyVersion = ver
		}
		*f.cipher, *f.digest = ct, s.blindIndex(tenantID, f.column, f.value)
	}
	return out, nil
}

// Open 实现 biz.PIISealer。
func (s *PIISealer) Open(ctx context.Context, tenantID, userID uuid.UUID, sealed biz.SealedPII) (biz.UserPII, error) {
	var out biz.UserPII
	for _, f := range []struct {
		column string
		cipher []byte
		value  *string
	}{
		{piiEmail, sealed.EmailCipher, &out.Email},
		{piiPhone, sealed.PhoneCipher, &out.Phone},
	} {
		if f.cipher == nil {
			continue
		}
		pt, err := s.cipher.Decrypt(ctx, piiAAD(tenantID, userID, f.column), f.cipher)
		if err != nil {
			return biz.UserPII{}, fmt.Errorf("解密用户 %s: %w", f.column, err)
		}
		*f.value = string(pt)
	}
	return out, nil
}

// blindIndex 计算盲索引：各段以 4 字节长度前缀编码后参与 HMAC。
func (s *PIISealer) blindIndex(tenantID uuid.UUID, column, value string) []byte {
	var msg []byte
	for _, part := range []string{piiIndexLabel, tenantID.String(), column, value} {
		msg = binary.BigEndian.AppendUint32(msg, uint32(len(part))) //nolint:gosec // PII 值长度远小于 4 GiB
		msg = append(msg, part...)
	}
	return crypto.HMACSHA256(s.hmacKey, msg)
}
