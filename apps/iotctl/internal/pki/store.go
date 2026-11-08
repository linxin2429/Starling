package pki

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"time"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/fsutil"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
)

// 信封加密的 AAD 取值：私钥密文绑定「平台 / pki_ca 表 / private_key 列 / CA ID」，
// 与 pki 服务落库时的列约定一致（SEC-22、SEC-23），防止密文在不同 CA 之间被替换。
const (
	// AADTenant 是平台级 CA 使用的租户标识（平台 CA 不属于任何租户）。
	AADTenant = "platform"
	// AADTable 是 CA 私钥所在的逻辑表名。
	AADTable = "pki_ca"
	// AADColumn 是 CA 私钥所在的逻辑列名。
	AADColumn = "private_key"
)

// 文件格式版本。
const (
	dekStoreFormat  = "iot-dek-store-v1"
	sealedKeyFormat = "iot-sealed-key-v1"
	// DEKStoreFile 是 wrapped DEK 文件名（0600）。
	DEKStoreFile = "dek-store.json"
)

// dekFile 是 dek-store.json 的内容：被 KEK 加密的数据密钥，不含任何明文密钥。
type dekFile struct {
	Format string     `json:"format"`
	DEKs   []dekEntry `json:"deks"`
}

type dekEntry struct {
	TenantID   string    `json:"tenantId"`
	Version    uint32    `json:"version"`
	Wrapped    string    `json:"wrapped"`
	KEKVersion uint32    `json:"kekVersion"`
	CreatedAt  time.Time `json:"createdAt"`
}

// sealedKey 是 *.key.sealed 文件的内容：PKCS#8 私钥的信封加密密文。
type sealedKey struct {
	Format string `json:"format"`
	// CAID 为 CA 标识（AAD 的行 ID）。
	CAID string `json:"caId"`
	// Tenant、Table、Column 为 AAD 的其余字段，便于 pki 服务导入时核对。
	Tenant string `json:"tenant"`
	Table  string `json:"table"`
	Column string `json:"column"`
	// KeyVersion 为加密所用的 DEK 版本（key_version 列）。
	KeyVersion uint32 `json:"keyVersion"`
	// Ciphertext 为 base64 编码的密文（private_key_cipher 列）。
	Ciphertext string `json:"ciphertext"`
}

// vault 封装目录内的 DEK 存储与信封加密器。
type vault struct {
	dir   string
	store *crypto.MemoryDEKStore
	env   *crypto.Envelope
}

// openVault 加载目录中的 dek-store.json（不存在时为空）并创建信封加密器。
func openVault(ctx context.Context, dir string, kms crypto.KMS, clk clock.Clock) (*vault, error) {
	store := crypto.NewMemoryDEKStore()
	path := filepath.Join(dir, DEKStoreFile)
	exists, err := fsutil.Exists(path)
	if err != nil {
		return nil, err
	}
	if exists {
		var f dekFile
		if err := fsutil.ReadJSON(path, &f); err != nil {
			return nil, fmt.Errorf("pki: %w", err)
		}
		if f.Format != dekStoreFormat {
			return nil, fmt.Errorf("pki: 不支持的 DEK 存储格式 %q", f.Format)
		}
		for _, d := range f.DEKs {
			wrapped, err := base64.StdEncoding.DecodeString(d.Wrapped)
			if err != nil {
				return nil, fmt.Errorf("pki: DEK %s v%d 编码非法: %w", d.TenantID, d.Version, err)
			}
			if err := store.Create(ctx, &crypto.WrappedDEK{
				TenantID: d.TenantID, Version: d.Version, Wrapped: wrapped,
				KEKVersion: d.KEKVersion, CreatedAt: d.CreatedAt,
			}); err != nil {
				return nil, fmt.Errorf("pki: 加载 DEK %s v%d: %w", d.TenantID, d.Version, err)
			}
		}
	}
	env, err := crypto.NewEnvelope(kms, store, clk, crypto.DefaultEnvelopeConfig())
	if err != nil {
		return nil, err
	}
	return &vault{dir: dir, store: store, env: env}, nil
}

// save 把 DEK 存储写回 dek-store.json。
func (v *vault) save(ctx context.Context) error {
	// MemoryDEKStore 没有「列出全部」接口：KEK 版本均小于 MaxUint32，ListStale(MaxUint32) 即全部记录
	all, err := v.store.ListStale(ctx, math.MaxUint32, 0)
	if err != nil {
		return fmt.Errorf("pki: 导出 DEK: %w", err)
	}
	f := dekFile{Format: dekStoreFormat, DEKs: make([]dekEntry, 0, len(all))}
	for _, d := range all {
		f.DEKs = append(f.DEKs, dekEntry{
			TenantID: d.TenantID, Version: d.Version, Wrapped: base64.StdEncoding.EncodeToString(d.Wrapped),
			KEKVersion: d.KEKVersion, CreatedAt: d.CreatedAt,
		})
	}
	if err := fsutil.WriteJSON(filepath.Join(v.dir, DEKStoreFile), f, fsutil.SecretPerm, true); err != nil {
		return fmt.Errorf("pki: %w", err)
	}
	return nil
}

// WrappedDEKCount 返回 dir 中 dek-store.json 里由 KEK 版本 kekVersion 包裹的数据密钥数量（只读文件，不需要 KMS）。
// 移除 KEK 版本前用于确认平台 CA 的数据密钥已全部 Rewrap；目录中没有 dek-store.json 时返回错误。
func WrappedDEKCount(dir string, kekVersion uint32) (int, error) {
	var f dekFile
	if err := fsutil.ReadJSON(filepath.Join(dir, DEKStoreFile), &f); err != nil {
		return 0, fmt.Errorf("pki: %w", err)
	}
	if f.Format != dekStoreFormat {
		return 0, fmt.Errorf("pki: 不支持的 DEK 存储格式 %q", f.Format)
	}
	n := 0
	for _, d := range f.DEKs {
		if d.KEKVersion == kekVersion {
			n++
		}
	}
	return n, nil
}

func aadFor(caID string) crypto.AAD {
	return crypto.AAD{TenantID: AADTenant, Table: AADTable, Column: AADColumn, RowID: caID}
}

// seal 加密私钥，返回 sealed 文件内容（由调用方以 0600 写出）与所用的 DEK 版本。
func (v *vault) seal(ctx context.Context, caID string, pkcs8 []byte) ([]byte, uint32, error) {
	ct, ver, err := v.env.Encrypt(ctx, aadFor(caID), pkcs8)
	if err != nil {
		return nil, 0, fmt.Errorf("pki: 加密 CA 私钥: %w", err)
	}
	sk := sealedKey{
		Format: sealedKeyFormat, CAID: caID, Tenant: AADTenant, Table: AADTable, Column: AADColumn,
		KeyVersion: ver, Ciphertext: base64.StdEncoding.EncodeToString(ct),
	}
	data, err := json.MarshalIndent(sk, "", "  ")
	if err != nil {
		return nil, 0, fmt.Errorf("pki: 编码 sealed 私钥: %w", err)
	}
	return append(data, '\n'), ver, nil
}

// unseal 读取 sealed 文件并解密，返回 PKCS#8 私钥（调用方用完后 clear）。
func (v *vault) unseal(ctx context.Context, caID, file string) ([]byte, error) {
	var sk sealedKey
	if err := fsutil.ReadJSON(filepath.Join(v.dir, filepath.Base(file)), &sk); err != nil {
		return nil, fmt.Errorf("pki: %w", err)
	}
	if sk.Format != sealedKeyFormat {
		return nil, fmt.Errorf("pki: 不支持的 sealed 私钥格式 %q", sk.Format)
	}
	if sk.CAID != caID {
		return nil, fmt.Errorf("pki: sealed 私钥属于 CA %s，期望 %s", sk.CAID, caID)
	}
	ct, err := base64.StdEncoding.DecodeString(sk.Ciphertext)
	if err != nil {
		return nil, fmt.Errorf("pki: sealed 私钥编码非法: %w", err)
	}
	pt, err := v.env.Decrypt(ctx, aadFor(caID), ct)
	if err != nil {
		if errors.Is(err, crypto.ErrDecrypt) {
			return nil, fmt.Errorf("pki: 解密 CA %s 的私钥失败（KEK 不匹配或文件被篡改）: %w", caID, err)
		}
		return nil, fmt.Errorf("pki: 解密 CA %s 的私钥: %w", caID, err)
	}
	return pt, nil
}
