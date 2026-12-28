package crypto

import (
	"crypto/sha256"
	"encoding/base32"
	"slices"
)

const (
	recoveryCodeCount = 10
	recoveryCodeSize  = 10 // 原始随机字节数，编码后为 16 个 Base32 字符。
)

// GenerateRecoveryCodes 生成 10 个互不相同的 80 位随机恢复码及对应摘要。
// 明文仅供一次性展示，调用方应在同一事务内用新摘要替换整批旧摘要。
func GenerateRecoveryCodes() (codes []string, hashes [][]byte) {
	codes = make([]string, 0, recoveryCodeCount)
	hashes = make([][]byte, 0, recoveryCodeCount)
	for len(codes) < recoveryCodeCount {
		code := base32.StdEncoding.EncodeToString(RandomBytes(recoveryCodeSize))
		hash := recoveryCodeHash(code)
		if slices.ContainsFunc(hashes, func(prev []byte) bool { return Equal(prev, hash) }) {
			continue
		}
		codes = append(codes, code)
		hashes = append(hashes, hash)
	}
	return codes, hashes
}

// ConsumeRecoveryCode 核对一个恢复码，匹配时返回移除该码后的摘要列表，不修改输入。
// 调用方须在锁定用户的事务内读取最新列表并保存返回值，提交后该码才失效。
func ConsumeRecoveryCode(hashes [][]byte, code string) (remaining [][]byte, ok bool) {
	if len(hashes) == 0 || len(hashes) > recoveryCodeCount ||
		len(code) != base32.StdEncoding.EncodedLen(recoveryCodeSize) {
		return hashes, false
	}
	for i := range len(code) {
		c := code[i]
		if (c < 'A' || c > 'Z') && (c < '2' || c > '7') {
			return hashes, false
		}
	}
	// 比较全部摘要，遇到重复存储的同一码也一并移除。
	hash := recoveryCodeHash(code)
	remaining = make([][]byte, 0, len(hashes))
	for _, stored := range hashes {
		if !Equal(stored, hash) {
			remaining = append(remaining, stored)
		}
	}
	return remaining, len(remaining) < len(hashes)
}

// recoveryCodeHash 的用途前缀是存储格式的一部分，修改后旧恢复码将无法核对。
func recoveryCodeHash(code string) []byte {
	sum := sha256.Sum256([]byte("starling:iam:mfa:recovery:v1\x00" + code))
	return sum[:]
}
