package crypto

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"fmt"
)

// RandomBytes 返回 n 字节密码学安全的随机数（crypto/rand）。n 必须为正数。
//
// Go 1.24 起 crypto/rand.Read 不会返回错误：系统随机源不可用时进程会直接终止，因此本函数不返回错误。
func RandomBytes(n int) []byte {
	if n <= 0 {
		panic(fmt.Sprintf("crypto: 随机字节长度必须为正数，实际为 %d", n)) // 程序员错误
	}
	b := make([]byte, n)
	_, _ = rand.Read(b) // Go 1.24 起永不返回错误
	return b
}

// RandomToken 返回 n 字节随机数的 base64url（无填充）编码，适合作为令牌、nonce、一次性口令等。
func RandomToken(n int) string {
	return base64.RawURLEncoding.EncodeToString(RandomBytes(n))
}

// Base62Alphabet 是 RandomBase62 使用的字母表：大写字母、小写字母、数字。
const Base62Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

// base62Limit 是拒绝采样的上界：248 = 62 × 4，小于它的字节对 62 取模是均匀的，其余字节丢弃。
const base62Limit = 248

// RandomBase62 返回 n 位 base62 随机串（crypto/rand 逐字节拒绝采样），用于 productKey、productSecret、
// deviceSecret 等平台生成的标识与凭据。n 为 0 时返回空串，n 为负数时 panic（程序员错误）。
func RandomBase62(n int) string {
	if n < 0 {
		panic(fmt.Sprintf("crypto: base62 随机串长度不能为负数，实际为 %d", n)) // 程序员错误
	}
	out := make([]byte, 0, n)
	// 每字节被接受的概率为 248/256，多取约 1/4 的字节使通常一轮即可凑足
	buf := make([]byte, n+n/4+1)
	for len(out) < n {
		_, _ = rand.Read(buf) // Go 1.24 起永不返回错误
		out = appendBase62(out, buf, n)
	}
	return string(out)
}

// appendBase62 把 src 中小于 base62Limit 的字节映射为字母表字符追加到 dst，直到 dst 长度达到 n。
func appendBase62(dst, src []byte, n int) []byte {
	for _, b := range src {
		if len(dst) == n {
			break
		}
		if b < base62Limit {
			dst = append(dst, Base62Alphabet[b%62])
		}
	}
	return dst
}

// Equal 以常量时间比较两个字节切片是否相等（SEC-33）。长度不同时立即返回 false，长度本身不视为秘密。
func Equal(a, b []byte) bool {
	return subtle.ConstantTimeCompare(a, b) == 1
}

// EqualString 以常量时间比较两个字符串是否相等，用于比较令牌、签名等秘密值。
func EqualString(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// SHA256Hex 返回 data 的 SHA-256 摘要的小写十六进制形式。
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
