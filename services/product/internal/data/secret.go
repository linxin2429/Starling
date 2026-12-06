package data

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// productKey 与 productSecret 的生成（设计 D1、D2、第 5.2 节）：base62，crypto/rand 逐字节拒绝采样（≥ 248 的字节丢弃，
// 248 = 62 × 4，保留的字节对 62 取模是均匀的）。productSecret 以租户 DEK 信封加密，AAD 绑定 {租户, product, secret, 产品 ID}。

const (
	base62Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	// base62Limit 是拒绝采样的上界：小于它的字节按 62 取模均匀。
	base62Limit = 248
	// ProductKeyLength 是平台生成的 productKey 长度（协议允许 8～32 位，约 5.2 × 10^19 种）。
	ProductKeyLength = 11
	// ProductSecretLength 是 productSecret 的长度。
	ProductSecretLength = 32
)

// productSecret 在信封加密 AAD 中的标识（第 5.2 节）。
const (
	secretTable  = "product"
	secretColumn = "secret"
)

// RandomBase62 返回 n 位 base62 随机串（crypto/rand 拒绝采样）。
func RandomBase62(n int) string {
	out := make([]byte, 0, n)
	buf := make([]byte, n+n/4+1)
	for len(out) < n {
		_, _ = rand.Read(buf) // crypto/rand.Read 不会返回错误（Go 1.24 起失败时进程终止）
		for _, b := range buf {
			if b < base62Limit && len(out) < n {
				out = append(out, base62Alphabet[b%62])
			}
		}
	}
	return string(out)
}

// NewProductKey 生成 11 位 base62 的 productKey。
func NewProductKey() string { return RandomBase62(ProductKeyLength) }

// FieldCipher 是字段级信封加密（*crypto.Envelope 满足）。
type FieldCipher interface {
	Encrypt(ctx context.Context, aad crypto.AAD, plaintext []byte) ([]byte, uint32, error)
	Decrypt(ctx context.Context, aad crypto.AAD, ciphertext []byte) ([]byte, error)
}

// ProductSecrets 实现 biz.ProductSecrets。错误信息只含操作说明与底层错误，不含密钥。
type ProductSecrets struct{ cipher FieldCipher }

var _ biz.ProductSecrets = (*ProductSecrets)(nil)

// NewProductSecrets 创建 productSecret 的生成与加解密端口。
func NewProductSecrets(cipher FieldCipher) (*ProductSecrets, error) {
	if cipher == nil {
		return nil, errors.New("product: productSecret 加密需要信封加密器")
	}
	return &ProductSecrets{cipher: cipher}, nil
}

func secretAAD(tenantID, productID uuid.UUID) crypto.AAD {
	return crypto.AAD{TenantID: tenantID.String(), Table: secretTable, Column: secretColumn, RowID: productID.String()}
}

// Generate 实现 biz.ProductSecrets。
func (*ProductSecrets) Generate() string { return RandomBase62(ProductSecretLength) }

// Seal 实现 biz.ProductSecrets。必须在业务事务之外调用（可能经 KMS 为租户生成 DEK）。
func (s *ProductSecrets) Seal(ctx context.Context, tenantID, productID uuid.UUID, secret string,
) (biz.SealedSecret, error) {
	ct, ver, err := s.cipher.Encrypt(ctx, secretAAD(tenantID, productID), []byte(secret))
	if err != nil {
		return biz.SealedSecret{}, fmt.Errorf("加密 productSecret: %w", err)
	}
	return biz.SealedSecret{Cipher: ct, KeyVersion: ver}, nil
}

// Open 实现 biz.ProductSecrets。必须在业务事务之外调用（DEK 缓存未命中时经 KMS 解包）。
func (s *ProductSecrets) Open(ctx context.Context, tenantID, productID uuid.UUID, sealed biz.SealedSecret,
) (string, error) {
	pt, err := s.cipher.Decrypt(ctx, secretAAD(tenantID, productID), sealed.Cipher)
	if err != nil {
		return "", fmt.Errorf("解密 productSecret: %w", err)
	}
	return string(pt), nil
}
