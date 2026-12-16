package crypto

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// KMS 是密钥加密密钥（KEK）的抽象：KEK 明文永不离开 KMS，调用方只拿到数据密钥（DEK）的明文与 wrapped 形式。
//
// aad 是绑定到 wrapped 结果上的上下文（Envelope 传入租户与 DEK 版本），Unwrap / Rewrap 时必须提供相同的值；
// LocalKMS 把它作为 AES-GCM 的附加认证数据，TransitKMS 把它作为 derived 密钥的 context。
// 实现必须可并发使用。
type KMS interface {
	// GenerateDataKey 生成一把新的 256 位数据密钥，返回明文与用当前 KEK 版本加密后的 wrapped 形式。
	GenerateDataKey(ctx context.Context, aad []byte) (plaintext, wrapped []byte, err error)
	// Wrap 用当前 KEK 版本加密已有的数据密钥（例如导入外部生成的密钥）。
	Wrap(ctx context.Context, plaintext, aad []byte) ([]byte, error)
	// Unwrap 解密 wrapped 数据密钥；aad 不匹配或数据被篡改时返回 ErrDecrypt。
	Unwrap(ctx context.Context, wrapped, aad []byte) ([]byte, error)
	// Rewrap 把 wrapped 数据密钥重新加密到当前 KEK 版本（KEK 轮换后使用），明文不返回给调用方。
	Rewrap(ctx context.Context, wrapped, aad []byte) ([]byte, error)
	// CurrentVersion 返回当前用于加密的 KEK 版本号。
	CurrentVersion(ctx context.Context) (uint32, error)
	// WrappedVersion 解析 wrapped 数据密钥所用的 KEK 版本号（不访问 KMS）。
	WrappedVersion(wrapped []byte) (uint32, error)
}

// KMS 提供方。
const (
	// KMSProviderLocal 使用本地 Keyring 作为 KEK，仅限开发与测试，生产模式拒绝启动。
	KMSProviderLocal = "local"
	// KMSProviderTransit 使用 OpenBao / Vault Transit 托管 KEK。
	KMSProviderTransit = "transit"
)

// KMSConfig 是 KMS 配置。
type KMSConfig struct {
	// Provider 为 local 或 transit，默认 local。
	Provider string `koanf:"provider"`
	// Local 为本地密钥环配置（Provider 为 local 时生效）。
	Local LocalKMSConfig `koanf:"local"`
	// Transit 为 OpenBao / Vault Transit 配置（Provider 为 transit 时生效）。
	Transit TransitConfig `koanf:"transit"`
}

// LocalKMSConfig 是本地 KEK 密钥环配置。
type LocalKMSConfig struct {
	// Primary 为加密使用的主版本号。
	Primary uint32 `koanf:"primary"`
	// Keys 为密钥环配置串 "1:<base64>,2:<base64>"（见 ParseKeyring），应通过 *_FILE secret 文件注入。
	// 生产环境禁止使用本地 KEK（见 KMSConfig.Validate），非空时同样执行密钥检查。
	Keys string `koanf:"keys" secret:"optional,keyring"`
}

// DefaultKMSConfig 返回默认配置（本地密钥环，Transit 使用默认挂载点与超时）。
func DefaultKMSConfig() KMSConfig {
	return KMSConfig{Provider: KMSProviderLocal, Transit: DefaultTransitConfig()}
}

// Validate 校验配置。production 为 true 时禁止使用本地 KEK（SEC-05、SEC-20），
// 并要求 Transit 地址使用 https（除非显式开启 transit.allow_insecure_http）。
func (c KMSConfig) Validate(production bool) error {
	switch c.Provider {
	case KMSProviderLocal:
		if production {
			return errors.New("crypto: 生产模式禁止使用本地 KEK（kms.provider=local），请配置 OpenBao / Vault Transit")
		}
		if c.Local.Keys == "" {
			return errors.New("crypto: 本地 KEK 未配置（kms.local.keys）")
		}
		return nil
	case KMSProviderTransit:
		if err := c.Transit.Validate(); err != nil {
			return err
		}
		https := strings.HasPrefix(strings.ToLower(c.Transit.Address), "https://")
		if production && !https && !c.Transit.AllowInsecureHTTP {
			return errors.New("crypto: 生产模式下 Transit 地址必须使用 https（令牌与 DEK 明文不得以明文 HTTP 传输）；" +
				"确有网格 mTLS 保护时可显式设置 kms.transit.allow_insecure_http")
		}
		return nil
	default:
		return fmt.Errorf("crypto: 未知的 KMS 提供方 %q", c.Provider)
	}
}

// NewKMS 按配置创建 KMS。client 为访问 Transit 使用的 HTTP 客户端，为 nil 时按配置创建；
// local 提供方忽略 client。调用方应先调用 Validate。
func NewKMS(cfg KMSConfig, client *http.Client) (KMS, error) {
	switch cfg.Provider {
	case KMSProviderLocal:
		kr, err := ParseKeyring(cfg.Local.Primary, cfg.Local.Keys)
		if err != nil {
			return nil, err
		}
		return NewLocalKMS(kr), nil
	case KMSProviderTransit:
		return NewTransitKMS(cfg.Transit, client)
	default:
		return nil, fmt.Errorf("crypto: 未知的 KMS 提供方 %q", cfg.Provider)
	}
}

// LocalKMS 是基于本地 Keyring 的 KMS 实现，仅用于开发环境与测试。
type LocalKMS struct {
	keyring *Keyring
}

var _ KMS = (*LocalKMS)(nil)

// NewLocalKMS 创建本地 KMS。
func NewLocalKMS(keyring *Keyring) *LocalKMS { return &LocalKMS{keyring: keyring} }

// GenerateDataKey 生成随机数据密钥并用主版本 KEK 加密。
func (l *LocalKMS) GenerateDataKey(_ context.Context, aad []byte) (plaintext, wrapped []byte, err error) {
	plaintext = GenerateKey()
	return plaintext, l.keyring.Encrypt(plaintext, aad), nil
}

// Wrap 用主版本 KEK 加密数据密钥。
func (l *LocalKMS) Wrap(_ context.Context, plaintext, aad []byte) ([]byte, error) {
	if len(plaintext) != KeySize {
		return nil, fmt.Errorf("crypto: 数据密钥长度应为 %d 字节，实际为 %d", KeySize, len(plaintext))
	}
	return l.keyring.Encrypt(plaintext, aad), nil
}

// Unwrap 解密数据密钥。
func (l *LocalKMS) Unwrap(_ context.Context, wrapped, aad []byte) ([]byte, error) {
	return l.keyring.Decrypt(wrapped, aad)
}

// Rewrap 解密后用主版本 KEK 重新加密（本地实现中明文只在进程内短暂存在）。
func (l *LocalKMS) Rewrap(_ context.Context, wrapped, aad []byte) ([]byte, error) {
	pt, err := l.keyring.Decrypt(wrapped, aad)
	if err != nil {
		return nil, err
	}
	defer clear(pt)
	return l.keyring.Encrypt(pt, aad), nil
}

// CurrentVersion 返回主版本号。
func (l *LocalKMS) CurrentVersion(context.Context) (uint32, error) {
	return l.keyring.PrimaryVersion(), nil
}

// WrappedVersion 返回 wrapped 数据密钥的 KEK 版本号。
func (l *LocalKMS) WrappedVersion(wrapped []byte) (uint32, error) { return CiphertextVersion(wrapped) }
