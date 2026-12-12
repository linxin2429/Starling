package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// deviceSecret 的生成与信封加密（设计 D3、第 5.2 节）：32 位 base62 随机串（pkg/crypto.RandomBase62，拒绝采样），以租户 DEK
// 加密，AAD 绑定 {租户, device, secret, 设备 ID}，因此重置时只需重新加密新值。

// DeviceSecretLength 是 deviceSecret 的长度（协议 §2.1）。
const DeviceSecretLength = 32

// deviceSecret 在信封加密 AAD 中的标识。
const (
	secretTable  = "device"
	secretColumn = "secret"
)

// FieldCipher 是字段级信封加密（*crypto.Envelope 满足）。
type FieldCipher interface {
	Encrypt(ctx context.Context, aad crypto.AAD, plaintext []byte) ([]byte, uint32, error)
	Decrypt(ctx context.Context, aad crypto.AAD, ciphertext []byte) ([]byte, error)
}

// DeviceSecrets 实现 biz.DeviceSecrets。错误信息只含操作说明与底层错误，不含密钥。
type DeviceSecrets struct{ cipher FieldCipher }

var _ biz.DeviceSecrets = (*DeviceSecrets)(nil)

// NewDeviceSecrets 创建 deviceSecret 的生成与加解密端口。
func NewDeviceSecrets(cipher FieldCipher) (*DeviceSecrets, error) {
	if cipher == nil {
		return nil, errors.New("device: deviceSecret 加密需要信封加密器")
	}
	return &DeviceSecrets{cipher: cipher}, nil
}

func secretAAD(tenantID, deviceID uuid.UUID) crypto.AAD {
	return crypto.AAD{TenantID: tenantID.String(), Table: secretTable, Column: secretColumn, RowID: deviceID.String()}
}

// Generate 实现 biz.DeviceSecrets。
func (*DeviceSecrets) Generate() string { return crypto.RandomBase62(DeviceSecretLength) }

// Seal 实现 biz.DeviceSecrets。必须在业务事务之外调用（可能经 KMS 为租户生成 DEK）。
func (s *DeviceSecrets) Seal(ctx context.Context, tenantID, deviceID uuid.UUID, secret string,
) (biz.SealedSecret, error) {
	ct, ver, err := s.cipher.Encrypt(ctx, secretAAD(tenantID, deviceID), []byte(secret))
	if err != nil {
		return biz.SealedSecret{}, fmt.Errorf("加密 deviceSecret: %w", err)
	}
	return biz.SealedSecret{Cipher: ct, KeyVersion: ver}, nil
}

// Open 实现 biz.DeviceSecrets。必须在业务事务之外调用（DEK 缓存未命中时经 KMS 解包）。
func (s *DeviceSecrets) Open(ctx context.Context, tenantID, deviceID uuid.UUID, sealed biz.SealedSecret,
) (string, error) {
	pt, err := s.cipher.Decrypt(ctx, secretAAD(tenantID, deviceID), sealed.Cipher)
	if err != nil {
		return "", fmt.Errorf("解密 deviceSecret: %w", err)
	}
	return string(pt), nil
}
