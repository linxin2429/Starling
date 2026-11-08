package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

const (
	// KeySize 是 AES-256 密钥长度（字节）。
	KeySize = 32

	formatV1   byte = 0x01
	headerSize      = 1 + 4 // 格式字节 + 版本号
	nonceSize       = 12
	tagSize         = 16
)

var (
	// ErrCiphertextMalformed 表示密文长度或格式版本不合法。
	ErrCiphertextMalformed = errors.New("crypto: 密文格式非法")
	// ErrKeyVersionNotFound 表示密文引用的密钥版本不存在（可能已被移除或尚未加载）。
	ErrKeyVersionNotFound = errors.New("crypto: 密钥版本不存在")
	// ErrDecrypt 表示认证解密失败：密文被篡改、AAD 不匹配或密钥错误。
	ErrDecrypt = errors.New("crypto: 解密失败")
)

// GenerateKey 生成一把新的 AES-256 密钥（32 字节随机数），供 iotctl 初始化与轮换密钥使用。
func GenerateKey() []byte { return RandomBytes(KeySize) }

// Keyring 是本地多版本 AES-256-GCM 密钥环：用主版本加密，按密文中的版本号选择密钥解密。
//
// 生产环境的 KEK 必须由 KMS / OpenBao Transit 托管（SEC-20），Keyring 只用于开发环境的本地 KEK
// （经 LocalKMS）以及单元测试。Keyring 构造后不可变，可并发使用；轮换时构造新的 Keyring。
type Keyring struct {
	primary uint32
	aeads   map[uint32]cipher.AEAD
}

// NewKeyring 创建密钥环。keys 为版本号 → 32 字节密钥，版本号必须为正数且包含 primary；
// 全零密钥视为未配置而被拒绝。传入的密钥切片在构造后不再被引用。
func NewKeyring(primary uint32, keys map[uint32][]byte) (*Keyring, error) {
	if len(keys) == 0 {
		return nil, errors.New("crypto: 密钥环至少需要一把密钥")
	}
	if _, ok := keys[primary]; !ok {
		return nil, fmt.Errorf("crypto: 主版本 %d 不在密钥环中", primary)
	}
	aeads := make(map[uint32]cipher.AEAD, len(keys))
	for v, k := range keys {
		if v == 0 {
			return nil, errors.New("crypto: 密钥版本号必须为正数")
		}
		aead, err := newAEAD(k)
		if err != nil {
			return nil, fmt.Errorf("crypto: 密钥版本 %d: %w", v, err)
		}
		aeads[v] = aead
	}
	return &Keyring{primary: primary, aeads: aeads}, nil
}

// ParseKeyring 从配置字符串创建密钥环。spec 形如 "1:<base64 密钥>,2:<base64 密钥>"，
// 密钥为标准 base64 编码的 32 字节；配置应通过 *_FILE secret 文件注入（SEC-11）。
func ParseKeyring(primary uint32, spec string) (*Keyring, error) {
	keys := make(map[uint32][]byte)
	for item := range strings.SplitSeq(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		ver, enc, ok := strings.Cut(item, ":")
		if !ok {
			return nil, errors.New("crypto: 密钥环配置项应为 <版本>:<base64 密钥>")
		}
		v, err := strconv.ParseUint(strings.TrimSpace(ver), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("crypto: 密钥环版本号 %q 非法: %w", ver, err)
		}
		k, err := base64.StdEncoding.DecodeString(strings.TrimSpace(enc))
		if err != nil {
			return nil, fmt.Errorf("crypto: 密钥版本 %d 不是合法的 base64: %w", v, err)
		}
		if _, dup := keys[uint32(v)]; dup {
			return nil, fmt.Errorf("crypto: 密钥版本 %d 重复", v)
		}
		keys[uint32(v)] = k
	}
	return NewKeyring(primary, keys)
}

// FormatKeyringEntry 把一把密钥格式化为 ParseKeyring 可解析的配置项 "<版本>:<base64 密钥>"。
func FormatKeyringEntry(version uint32, key []byte) string {
	return strconv.FormatUint(uint64(version), 10) + ":" + base64.StdEncoding.EncodeToString(key)
}

// PrimaryVersion 返回加密使用的主版本号。
func (k *Keyring) PrimaryVersion() uint32 { return k.primary }

// Versions 返回密钥环中全部版本号（升序）。
func (k *Keyring) Versions() []uint32 {
	vs := make([]uint32, 0, len(k.aeads))
	for v := range k.aeads {
		vs = append(vs, v)
	}
	slices.Sort(vs)
	return vs
}

// Encrypt 用主版本密钥加密，aad 为附加认证数据（解密时必须提供相同的值）。
func (k *Keyring) Encrypt(plaintext, aad []byte) []byte {
	return seal(k.aeads[k.primary], k.primary, plaintext, aad)
}

// Decrypt 按密文中的版本号选择密钥解密并校验 aad。
func (k *Keyring) Decrypt(ciphertext, aad []byte) ([]byte, error) {
	v, err := CiphertextVersion(ciphertext)
	if err != nil {
		return nil, err
	}
	aead, ok := k.aeads[v]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrKeyVersionNotFound, v)
	}
	return open(aead, ciphertext, aad)
}

// CiphertextVersion 返回本包密文（Keyring 或 Envelope 生成）中的密钥版本号。
// 对 Envelope 密文而言即租户 DEK 版本，应与 <字段>_cipher 一起保存为 key_version 列。
func CiphertextVersion(ciphertext []byte) (uint32, error) {
	if len(ciphertext) < headerSize+nonceSize+tagSize || ciphertext[0] != formatV1 {
		return 0, ErrCiphertextMalformed
	}
	return binary.BigEndian.Uint32(ciphertext[1:headerSize]), nil
}

func newAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("密钥长度应为 %d 字节，实际为 %d", KeySize, len(key))
	}
	if allZero(key) {
		return nil, errors.New("密钥不能全为 0")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("创建 AES: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("创建 GCM: %w", err)
	}
	return aead, nil
}

func allZero(b []byte) bool {
	var acc byte
	for _, c := range b {
		acc |= c
	}
	return acc == 0
}

// seal 生成格式 V1 的密文：头部（格式 + 版本）| nonce | 密文与标签；头部与 aad 一起参与认证。
func seal(aead cipher.AEAD, version uint32, plaintext, aad []byte) []byte {
	out := make([]byte, headerSize+nonceSize, headerSize+nonceSize+len(plaintext)+tagSize)
	out[0] = formatV1
	binary.BigEndian.PutUint32(out[1:headerSize], version)
	copy(out[headerSize:], RandomBytes(nonceSize))
	nonce := out[headerSize : headerSize+nonceSize]
	return aead.Seal(out, nonce, plaintext, fullAAD(out[:headerSize], aad))
}

// open 解密格式 V1 的密文；调用方已校验过长度与格式字节。
func open(aead cipher.AEAD, ciphertext, aad []byte) ([]byte, error) {
	nonce := ciphertext[headerSize : headerSize+nonceSize]
	pt, err := aead.Open(nil, nonce, ciphertext[headerSize+nonceSize:], fullAAD(ciphertext[:headerSize], aad))
	if err != nil {
		return nil, ErrDecrypt
	}
	return pt, nil
}

func fullAAD(header, aad []byte) []byte {
	out := make([]byte, 0, len(header)+len(aad))
	out = append(out, header...)
	return append(out, aad...)
}
