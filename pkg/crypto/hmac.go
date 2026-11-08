package crypto

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// HMACSHA256 计算 HMAC-SHA256。parts 按顺序拼接后参与计算（等价于把它们连接成一段数据），
// 调用方必须保证拼接方式无歧义（例如使用分隔符或长度前缀）。
func HMACSHA256(key []byte, parts ...[]byte) []byte {
	m := hmac.New(sha256.New, key)
	for _, p := range parts {
		m.Write(p)
	}
	return m.Sum(nil)
}

// HMACSHA256Hex 计算 HMAC-SHA256 并返回小写十六进制形式。
func HMACSHA256Hex(key []byte, parts ...[]byte) string {
	return hex.EncodeToString(HMACSHA256(key, parts...))
}

// VerifyHMACSHA256 以常量时间校验 mac 是否为 parts 的 HMAC-SHA256。
func VerifyHMACSHA256(key, mac []byte, parts ...[]byte) bool {
	return hmac.Equal(mac, HMACSHA256(key, parts...))
}

// VerifyHMACSHA256Hex 以常量时间校验十六进制形式的 HMAC-SHA256；macHex 不是合法十六进制时返回 false。
func VerifyHMACSHA256Hex(key []byte, macHex string, parts ...[]byte) bool {
	mac, err := hex.DecodeString(macHex)
	if err != nil {
		return false
	}
	return VerifyHMACSHA256(key, mac, parts...)
}
