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
