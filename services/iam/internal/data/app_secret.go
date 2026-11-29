package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 访问密钥 SK 在信封加密 AAD 中的标识（设计第 8.3 节）。
const (
	accessKeyTable        = "app_access_key"
	accessKeySecretColumn = "secret"
)

// 凭据长度（ADR-0025）：AK 随机段 16 字节，SK 为 32 字节随机数的 base64url（43 个字符）。
const (
	accessKeyRandomBytes = 16
	accessKeySecretBytes = 32
)

// SecretSealer 实现 biz.SecretSealer：SK 用租户 DEK 信封加密，AAD 绑定 {租户, app_access_key, secret, 密钥行 ID}。
// 错误信息只含操作说明与底层错误，不含 SK。
type SecretSealer struct {
	cipher FieldCipher
}

var _ biz.SecretSealer = (*SecretSealer)(nil)

// NewSecretSealer 创建 SK 加密端口。
func NewSecretSealer(cipher FieldCipher) (*SecretSealer, error) {
	if cipher == nil {
		return nil, errors.New("iam: 访问密钥 SK 加密需要信封加密器")
	}
	return &SecretSealer{cipher: cipher}, nil
}

func accessKeyAAD(tenantID, keyID uuid.UUID) crypto.AAD {
	return crypto.AAD{
		TenantID: tenantID.String(), Table: accessKeyTable, Column: accessKeySecretColumn, RowID: keyID.String(),
	}
}

// SealSecret 实现 biz.SecretSealer。必须在业务事务之外调用（可能经 KMS 为租户生成 DEK）。
func (s *SecretSealer) SealSecret(ctx context.Context, tenantID, keyID uuid.UUID, secret string,
) ([]byte, uint32, error) {
	ct, ver, err := s.cipher.Encrypt(ctx, accessKeyAAD(tenantID, keyID), []byte(secret))
	if err != nil {
		return nil, 0, fmt.Errorf("加密访问密钥 SK: %w", err)
	}
	return ct, ver, nil
}

// OpenSecret 实现 biz.SecretSealer。必须在业务事务之外调用（DEK 缓存未命中时经 KMS 解包）。
func (s *SecretSealer) OpenSecret(ctx context.Context, tenantID, keyID uuid.UUID, cipher []byte) ([]byte, error) {
	pt, err := s.cipher.Decrypt(ctx, accessKeyAAD(tenantID, keyID), cipher)
	if err != nil {
		return nil, fmt.Errorf("解密访问密钥 SK: %w", err)
	}
	return pt, nil
}

// CredentialGenerator 实现 biz.CredentialGenerator（crypto/rand）。
type CredentialGenerator struct{}

var _ biz.CredentialGenerator = CredentialGenerator{}

// NewCredentialGenerator 创建凭据生成器。
func NewCredentialGenerator() CredentialGenerator { return CredentialGenerator{} }

// NewCredentials 实现 biz.CredentialGenerator。
func (CredentialGenerator) NewCredentials(tenantID uuid.UUID) (accessKeyID, secret string) {
	return biz.FormatAccessKeyID(tenantID, [accessKeyRandomBytes]byte(crypto.RandomBytes(accessKeyRandomBytes))),
		crypto.RandomToken(accessKeySecretBytes)
}
