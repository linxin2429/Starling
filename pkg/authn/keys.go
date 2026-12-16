package authn

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// ErrKeyNotFound 表示找不到 kid 对应的验签公钥（KeyResolver 返回，校验方映射为 ErrTokenInvalid）。
var ErrKeyNotFound = errors.New("authn: 未知的密钥标识")

// KeyResolver 按 kid 返回验签公钥。KeySet（本地）与 RemoteJWKS（远程拉取）实现该接口。
type KeyResolver interface {
	// PublicKey 返回 kid 对应的 Ed25519 公钥；不存在时返回 ErrKeyNotFound。
	PublicKey(ctx context.Context, kid string) (ed25519.PublicKey, error)
}

// SigningKey 是带标识的 Ed25519 签名私钥。
type SigningKey struct {
	// ID 为密钥标识（JWT 头的 kid）。
	ID string
	// PrivateKey 为 Ed25519 私钥。
	PrivateKey ed25519.PrivateKey
}

// PublicKey 是带标识的 Ed25519 验签公钥。
type PublicKey struct {
	// ID 为密钥标识（kid）。
	ID string
	// Key 为 Ed25519 公钥。
	Key ed25519.PublicKey
}

// GenerateSigningKey 生成新的 Ed25519 签名密钥，kid 取 RFC 7638 JWK 指纹。供 iotctl 初始化与轮换使用。
func GenerateSigningKey() (SigningKey, error) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return SigningKey{}, fmt.Errorf("authn: 生成 Ed25519 密钥: %w", err)
	}
	return NewSigningKey("", priv)
}

// NewSigningKey 用已有私钥构造签名密钥；id 为空时使用 RFC 7638 JWK 指纹。
func NewSigningKey(id string, priv ed25519.PrivateKey) (SigningKey, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return SigningKey{}, errors.New("authn: Ed25519 私钥长度非法")
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok {
		return SigningKey{}, errors.New("authn: Ed25519 公钥类型异常")
	}
	if id == "" {
		id = Thumbprint(pub)
	}
	return SigningKey{ID: id, PrivateKey: slices.Clone(priv)}, nil
}

// Public 返回对应的验签公钥。
func (k SigningKey) Public() PublicKey {
	pub, _ := k.PrivateKey.Public().(ed25519.PublicKey)
	return PublicKey{ID: k.ID, Key: pub}
}

// MarshalPEM 以 PKCS#8 PEM（"PRIVATE KEY"）编码私钥，用于写入 secret。
func (k SigningKey) MarshalPEM() ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(k.PrivateKey)
	if err != nil {
		return nil, fmt.Errorf("authn: 编码私钥: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// ParseSigningKeyPEM 解析 PKCS#8 PEM 编码的 Ed25519 私钥；id 为空时使用 JWK 指纹。
func ParseSigningKeyPEM(id string, data []byte) (SigningKey, error) {
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "PRIVATE KEY" {
		return SigningKey{}, errors.New("authn: 私钥应为 PKCS#8 PEM（PRIVATE KEY）")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return SigningKey{}, fmt.Errorf("authn: 解析私钥: %w", err)
	}
	priv, ok := key.(ed25519.PrivateKey)
	if !ok {
		return SigningKey{}, errors.New("authn: 私钥不是 Ed25519")
	}
	return NewSigningKey(id, priv)
}

// MarshalPublicKeyPEM 以 PKIX PEM（"PUBLIC KEY"）编码公钥。
func MarshalPublicKeyPEM(pub ed25519.PublicKey) ([]byte, error) {
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, fmt.Errorf("authn: 编码公钥: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), nil
}

// ParsePublicKeyPEM 解析 PKIX PEM 编码的 Ed25519 公钥；id 为空时使用 JWK 指纹。
func ParsePublicKeyPEM(id string, data []byte) (PublicKey, error) {
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "PUBLIC KEY" {
		return PublicKey{}, errors.New("authn: 公钥应为 PKIX PEM（PUBLIC KEY）")
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return PublicKey{}, fmt.Errorf("authn: 解析公钥: %w", err)
	}
	pub, ok := key.(ed25519.PublicKey)
	if !ok {
		return PublicKey{}, errors.New("authn: 公钥不是 Ed25519")
	}
	if id == "" {
		id = Thumbprint(pub)
	}
	return PublicKey{ID: id, Key: pub}, nil
}

// Thumbprint 返回 Ed25519 公钥的 RFC 7638 JWK 指纹（SHA-256，base64url 无填充）。
func Thumbprint(pub ed25519.PublicKey) string {
	// 规范 JSON：成员按字典序，无空白
	canonical := `{"crv":"Ed25519","kty":"OKP","x":"` + base64.RawURLEncoding.EncodeToString(pub) + `"}`
	sum := sha256.Sum256([]byte(canonical))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// KeySet 是一组 JWT 密钥：至多一把当前签名私钥，以及若干只用于验签的公钥（轮换期间的旧密钥、其他签发方的密钥）。
//
// 轮换流程：先把新公钥发布到所有校验方（AddPublicKey 或更新 JWKS），再 Rotate 切换签名密钥，
// 旧密钥保留为只验签，等旧令牌全部过期后 Retire。KeySet 可并发使用。
type KeySet struct {
	mu      sync.RWMutex
	signing *SigningKey                  // 由 mu 保护；nil 表示只验签
	public  map[string]ed25519.PublicKey // 由 mu 保护：kid → 公钥（含签名密钥的公钥）
	order   []string                     // 由 mu 保护：kid 的加入顺序，JWKS 输出保持稳定
}

var _ KeyResolver = (*KeySet)(nil)

// NewKeySet 创建密钥集。signing 为 nil 时只能验签；verifyOnly 为额外的验签公钥。kid 不能重复。
func NewKeySet(signing *SigningKey, verifyOnly ...PublicKey) (*KeySet, error) {
	ks := &KeySet{public: make(map[string]ed25519.PublicKey)}
	if signing != nil {
		if err := validateSigningKey(*signing); err != nil {
			return nil, err
		}
		k := SigningKey{ID: signing.ID, PrivateKey: slices.Clone(signing.PrivateKey)}
		ks.signing = &k
		ks.add(k.Public())
	}
	for _, p := range verifyOnly {
		if err := ks.AddPublicKey(p); err != nil {
			return nil, err
		}
	}
	if len(ks.public) == 0 {
		return nil, errors.New("authn: 密钥集至少需要一把密钥")
	}
	return ks, nil
}

func validateSigningKey(k SigningKey) error {
	if k.ID == "" || len(k.PrivateKey) != ed25519.PrivateKeySize {
		return errors.New("authn: 签名密钥的 ID 不能为空且私钥必须为 Ed25519")
	}
	return nil
}

// AddPublicKey 增加一把只验签的公钥；kid 已存在时返回错误。
func (s *KeySet) AddPublicKey(p PublicKey) error {
	if p.ID == "" || len(p.Key) != ed25519.PublicKeySize {
		return errors.New("authn: 公钥的 ID 不能为空且必须为 Ed25519")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.public[p.ID]; dup {
		return fmt.Errorf("authn: 密钥标识 %q 重复", p.ID)
	}
	s.add(p)
	return nil
}

// add 加入公钥；调用方需持有写锁或处于构造阶段。
func (s *KeySet) add(p PublicKey) {
	s.public[p.ID] = slices.Clone(p.Key)
	s.order = append(s.order, p.ID)
}

// Rotate 把 next 设为新的签名密钥，原签名密钥降为只验签。
// next 的公钥若已通过 AddPublicKey 预先发布（kid 相同且公钥一致），只切换签名密钥；
// kid 已存在但公钥不同时返回错误。
func (s *KeySet) Rotate(next SigningKey) error {
	if err := validateSigningKey(next); err != nil {
		return err
	}
	k := SigningKey{ID: next.ID, PrivateKey: slices.Clone(next.PrivateKey)}
	pub := k.Public()
	s.mu.Lock()
	defer s.mu.Unlock()
	if published, dup := s.public[k.ID]; dup {
		if !published.Equal(pub.Key) {
			return fmt.Errorf("authn: 密钥标识 %q 重复且公钥不一致", k.ID)
		}
		s.signing = &k
		return nil
	}
	s.signing = &k
	s.add(pub)
	return nil
}

// Retire 移除一把只验签的密钥（旧令牌已全部过期后调用）；不能移除当前签名密钥。
func (s *KeySet) Retire(kid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.signing != nil && s.signing.ID == kid {
		return errors.New("authn: 不能移除当前签名密钥")
	}
	if _, ok := s.public[kid]; !ok {
		return fmt.Errorf("%w: %s", ErrKeyNotFound, kid)
	}
	delete(s.public, kid)
	s.order = slices.DeleteFunc(s.order, func(id string) bool { return id == kid })
	return nil
}

// PublicKey 返回 kid 对应的公钥。
func (s *KeySet) PublicKey(_ context.Context, kid string) (ed25519.PublicKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	k, ok := s.public[kid]
	if !ok {
		return nil, ErrKeyNotFound
	}
	return k, nil
}

// SigningKeyID 返回当前签名密钥的 kid；只验签的密钥集返回空字符串。
func (s *KeySet) SigningKeyID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.signing == nil {
		return ""
	}
	return s.signing.ID
}

// signingKey 返回当前签名密钥。
func (s *KeySet) signingKey() (SigningKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.signing == nil {
		return SigningKey{}, errorx.Internal(errorx.ReasonInternal, "密钥集没有签名密钥")
	}
	return *s.signing, nil
}

// publicKeys 按加入顺序返回全部公钥。
func (s *KeySet) publicKeys() []PublicKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]PublicKey, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, PublicKey{ID: id, Key: s.public[id]})
	}
	return out
}

// KeyConfig 是单把密钥的配置；PrivateKey 与 PublicKey 二选一，均为 PEM 文本，应通过 *_FILE secret 文件注入。
type KeyConfig struct {
	// ID 为密钥标识，为空时使用 JWK 指纹。
	ID string `koanf:"id"`
	// PrivateKey 为 PKCS#8 PEM 私钥（签发方配置）；非空时生产环境执行密钥检查，
	// 开发私钥可通过 conf.SecretPolicy.DenySHA256 按指纹拦截。
	PrivateKey string `koanf:"private_key" secret:"optional"`
	// PublicKey 为 PKIX PEM 公钥（只验签时配置）。
	PublicKey string `koanf:"public_key" secret:"optional"`
}

// KeySetConfig 是密钥集配置。
type KeySetConfig struct {
	// Active 为签名使用的密钥 ID；为空表示只验签。
	Active string `koanf:"active"`
	// Keys 为全部密钥。
	Keys []KeyConfig `koanf:"keys"`
}

// NewKeySetFromConfig 按配置创建密钥集。
func NewKeySetFromConfig(cfg KeySetConfig) (*KeySet, error) {
	var signing *SigningKey
	var verify []PublicKey
	for i, kc := range cfg.Keys {
		switch {
		case kc.PrivateKey != "" && kc.PublicKey == "":
			k, err := ParseSigningKeyPEM(kc.ID, []byte(kc.PrivateKey))
			if err != nil {
				return nil, fmt.Errorf("authn: 第 %d 把密钥: %w", i, err)
			}
			if k.ID == cfg.Active {
				signing = &k
				continue
			}
			verify = append(verify, k.Public())
		case kc.PublicKey != "" && kc.PrivateKey == "":
			p, err := ParsePublicKeyPEM(kc.ID, []byte(kc.PublicKey))
			if err != nil {
				return nil, fmt.Errorf("authn: 第 %d 把密钥: %w", i, err)
			}
			verify = append(verify, p)
		default:
			return nil, fmt.Errorf("authn: 第 %d 把密钥必须且只能配置 private_key 或 public_key 之一", i)
		}
	}
	if cfg.Active != "" && signing == nil {
		return nil, fmt.Errorf("authn: 未找到签名密钥 %q 的私钥", cfg.Active)
	}
	return NewKeySet(signing, verify...)
}
