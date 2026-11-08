package crypto

import (
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"golang.org/x/crypto/argon2"
)

// argon2id 参数的下限（OWASP 推荐的最低配置，SEC-31）与解析上限（防止被篡改的哈希串耗尽资源）。
const (
	minPasswordMemoryKiB  = 19 * 1024
	minPasswordIterations = 2
	minPasswordSaltBytes  = 16
	minPasswordKeyBytes   = 32

	maxPasswordMemoryKiB   = 1024 * 1024 // 1 GiB
	maxPasswordIterations  = 64
	maxPasswordParallelism = 64
	maxPasswordSaltBytes   = 64
	maxPasswordKeyBytes    = 64

	// MaxPasswordBytes 是口令的最大字节数，超长口令直接拒绝，避免被用来放大哈希计算量。
	MaxPasswordBytes = 1024

	phcAlgorithm = "argon2id"
	// maxPHCBytes 是 PHC 哈希串的长度上限（合法串最长约 210 字节），超长输入直接拒绝。
	maxPHCBytes = 256
)

var (
	// ErrPasswordHashMalformed 表示口令哈希串不是本包支持的 argon2id PHC 格式，或参数超出允许范围。
	ErrPasswordHashMalformed = errors.New("crypto: 口令哈希格式非法")
	// ErrPasswordTooLong 表示口令超过 MaxPasswordBytes。
	ErrPasswordTooLong = errors.New("crypto: 口令过长")
)

// PasswordParams 是 argon2id 参数。
type PasswordParams struct {
	// MemoryKiB 为内存开销（KiB），不低于 19456（19 MiB）。
	MemoryKiB uint32 `koanf:"memory_kib"`
	// Iterations 为迭代次数，不低于 2。
	Iterations uint32 `koanf:"iterations"`
	// Parallelism 为并行度，不低于 1。
	Parallelism uint8 `koanf:"parallelism"`
	// SaltBytes 为随机盐长度（字节），不低于 16。
	SaltBytes uint32 `koanf:"salt_bytes"`
	// KeyBytes 为输出哈希长度（字节），不低于 32。
	KeyBytes uint32 `koanf:"key_bytes"`
}

// DefaultPasswordParams 返回默认参数：OWASP 推荐配置之一（19 MiB、2 次迭代、并行度 1），
// 盐 16 字节、输出 32 字节。可按压测结果上调，已有哈希会在下次登录时经 NeedsRehash 升级。
func DefaultPasswordParams() PasswordParams {
	return PasswordParams{
		MemoryKiB:   minPasswordMemoryKiB,
		Iterations:  minPasswordIterations,
		Parallelism: 1,
		SaltBytes:   minPasswordSaltBytes,
		KeyBytes:    minPasswordKeyBytes,
	}
}

// Validate 校验参数不低于安全下限且不超过上限。
func (p PasswordParams) Validate() error {
	switch {
	case p.MemoryKiB < minPasswordMemoryKiB || p.MemoryKiB > maxPasswordMemoryKiB:
		return fmt.Errorf("crypto: argon2id 内存参数 %d KiB 超出范围 [%d, %d]",
			p.MemoryKiB, minPasswordMemoryKiB, maxPasswordMemoryKiB)
	case p.Iterations < minPasswordIterations || p.Iterations > maxPasswordIterations:
		return fmt.Errorf("crypto: argon2id 迭代次数 %d 超出范围 [%d, %d]",
			p.Iterations, minPasswordIterations, maxPasswordIterations)
	case p.Parallelism < 1 || p.Parallelism > maxPasswordParallelism:
		return fmt.Errorf("crypto: argon2id 并行度 %d 超出范围 [1, %d]", p.Parallelism, maxPasswordParallelism)
	case p.SaltBytes < minPasswordSaltBytes || p.SaltBytes > maxPasswordSaltBytes:
		return fmt.Errorf("crypto: argon2id 盐长度 %d 超出范围 [%d, %d]",
			p.SaltBytes, minPasswordSaltBytes, maxPasswordSaltBytes)
	case p.KeyBytes < minPasswordKeyBytes || p.KeyBytes > maxPasswordKeyBytes:
		return fmt.Errorf("crypto: argon2id 输出长度 %d 超出范围 [%d, %d]",
			p.KeyBytes, minPasswordKeyBytes, maxPasswordKeyBytes)
	default:
		return nil
	}
}

// PasswordHasher 使用 argon2id 计算与校验口令哈希，输出 PHC 字符串：
//
//	$argon2id$v=19$m=19456,t=2,p=1$<base64 盐>$<base64 哈希>
//
// base64 为标准字母表、无填充。PasswordHasher 不可变，可并发使用。
type PasswordHasher struct {
	params PasswordParams
}

// NewPasswordHasher 创建口令哈希器；参数低于安全下限时返回错误。
func NewPasswordHasher(params PasswordParams) (*PasswordHasher, error) {
	if err := params.Validate(); err != nil {
		return nil, err
	}
	return &PasswordHasher{params: params}, nil
}

// Params 返回当前使用的参数。
func (h *PasswordHasher) Params() PasswordParams { return h.params }

// Hash 计算口令的 argon2id 哈希，每次使用新的随机盐。
func (h *PasswordHasher) Hash(password string) (string, error) {
	if len(password) > MaxPasswordBytes {
		return "", ErrPasswordTooLong
	}
	p := h.params
	salt := RandomBytes(int(p.SaltBytes))
	key := argon2.IDKey([]byte(password), salt, p.Iterations, p.MemoryKiB, p.Parallelism, p.KeyBytes)
	return encodePHC(p, salt, key), nil
}

// Verify 校验口令是否与哈希匹配，以常量时间比较。口令不匹配返回 (false, nil)；
// 哈希串格式非法返回 ErrPasswordHashMalformed；口令超长视为不匹配。
func (h *PasswordHasher) Verify(password, encoded string) (bool, error) {
	p, salt, key, err := decodePHC(encoded)
	if err != nil {
		return false, err
	}
	if len(password) > MaxPasswordBytes {
		return false, nil
	}
	got := argon2.IDKey([]byte(password), salt, p.Iterations, p.MemoryKiB, p.Parallelism, p.KeyBytes)
	return subtle.ConstantTimeCompare(got, key) == 1, nil
}

// NeedsRehash 判断哈希是否需要用当前参数重新计算：格式非法或参数（含盐与输出长度）与当前配置不同时返回 true。
// 调用方应在口令校验成功后检查，并用明文口令重新 Hash 后保存。
func (h *PasswordHasher) NeedsRehash(encoded string) bool {
	p, _, _, err := decodePHC(encoded)
	return err != nil || p != h.params
}

func encodePHC(p PasswordParams, salt, key []byte) string {
	b64 := base64.RawStdEncoding
	return fmt.Sprintf("$%s$v=%d$m=%d,t=%d,p=%d$%s$%s", phcAlgorithm, argon2.Version,
		p.MemoryKiB, p.Iterations, p.Parallelism, b64.EncodeToString(salt), b64.EncodeToString(key))
}

// decodePHC 严格解析 argon2id 的 PHC 字符串，并校验参数在允许范围内。
func decodePHC(encoded string) (PasswordParams, []byte, []byte, error) {
	var p PasswordParams
	if len(encoded) > maxPHCBytes {
		return p, nil, nil, ErrPasswordHashMalformed
	}
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != phcAlgorithm ||
		parts[2] != "v="+strconv.Itoa(argon2.Version) {
		return p, nil, nil, ErrPasswordHashMalformed
	}
	m, t, par, ok := parsePHCParams(parts[3])
	if !ok {
		return p, nil, nil, ErrPasswordHashMalformed
	}
	b64 := base64.RawStdEncoding.Strict()
	salt, err := b64.DecodeString(parts[4])
	if err != nil {
		return p, nil, nil, ErrPasswordHashMalformed
	}
	key, err := b64.DecodeString(parts[5])
	if err != nil {
		return p, nil, nil, ErrPasswordHashMalformed
	}
	p = PasswordParams{
		MemoryKiB: m, Iterations: t, Parallelism: par,
		SaltBytes: uint32(len(salt)), KeyBytes: uint32(len(key)), //nolint:gosec // 长度受 Validate 上限约束
	}
	if err := p.Validate(); err != nil {
		return PasswordParams{}, nil, nil, fmt.Errorf("%w: %w", ErrPasswordHashMalformed, err)
	}
	return p, salt, key, nil
}

// parsePHCParams 解析 "m=<内存>,t=<迭代>,p=<并行度>"，顺序固定。
func parsePHCParams(s string) (m, t uint32, p uint8, ok bool) {
	fields := strings.Split(s, ",")
	if len(fields) != 3 {
		return 0, 0, 0, false
	}
	vals := make([]uint32, 0, 3)
	for i, name := range []string{"m=", "t=", "p="} {
		v, found := strings.CutPrefix(fields[i], name)
		if !found {
			return 0, 0, 0, false
		}
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil || n > math.MaxUint32 {
			return 0, 0, 0, false
		}
		vals = append(vals, uint32(n))
	}
	par := vals[2]
	if par > math.MaxUint8 || par > maxPasswordParallelism {
		return 0, 0, 0, false
	}
	return vals[0], vals[1], uint8(par), true
}
