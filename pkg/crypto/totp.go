package crypto

import (
	"crypto/hmac"
	"crypto/sha1" //nolint:gosec // SEC-32、ADR-0063 限定 RFC 6238 TOTP 使用 HMAC-SHA1。
	"encoding/base32"
	"encoding/binary"
	"time"
)

const (
	totpSecretSize  = 20
	totpStepSeconds = 30
	totpDigits      = 6
)

// GenerateTOTPSecret 生成独立的 20 字节 TOTP 密钥和供验证器绑定的 Base32 文本。
// 原始密钥须经信封加密后保存，文本只在绑定时展示。
func GenerateTOTPSecret() (secret []byte, encoded string) {
	secret = RandomBytes(totpSecretSize)
	return secret, base32.StdEncoding.EncodeToString(secret)
}

// VerifyTOTP 核对 now 所在的 30 秒时间步及前后各一步，返回匹配且比 lastUsedStep 更新的时间步。
// 首次绑定时 lastUsedStep 传 -1。调用方仍须在会话事务内按 last_used_step < step 条件更新，防止并发重放。
func VerifyTOTP(secret []byte, code string, now time.Time, lastUsedStep int64) (step int64, ok bool) {
	unix := now.Unix()
	if len(secret) != totpSecretSize || allZero(secret) || len(code) != totpDigits || unix < 0 || lastUsedStep < -1 {
		return 0, false
	}

	current := unix / totpStepSeconds
	matched := int64(-1)
	// 始终比较整个窗口。同一验证码恰好命中多步时，取最新一步，防止后一次提交再次推进。
	for candidate := max(current-1, 0); candidate <= current+1; candidate++ {
		n := hotpValue(secret, uint64(candidate))
		var digits [totpDigits]byte
		for i := len(digits) - 1; i >= 0; i-- {
			digits[i] = '0' + byte(n%10)
			n /= 10
		}
		if Equal(digits[:], []byte(code)) {
			matched = candidate
		}
	}
	if matched <= lastUsedStep {
		return 0, false
	}
	return matched, true
}

// hotpValue 按 RFC 4226 第 5.3 节对计数器的 HMAC 做动态截断，保留低 31 位。
func hotpValue(secret []byte, counter uint64) uint32 {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], counter)
	mac := hmac.New(sha1.New, secret)
	mac.Write(buf[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0xf
	return binary.BigEndian.Uint32(sum[offset:]) & 0x7fff_ffff
}
