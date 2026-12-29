// Package devicesign 实现一机一密的签名与口令（设备协议 §2.4）、动态注册签名（§2.6）与 PSK 派生（§2.9）。
// connector、设备 SDK 与模拟器共用。
//
// 校验方的顺序：Parse 解析口令，CheckExpiry 判定 et 窗口，Verify 比较签名。密钥为空时 Verify 与 VerifyRegister
// 一律返回 false。
package devicesign

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/url"
	"strconv"
	"time"
)

const (
	// MaxPasswordBytes 是口令的长度上限（设备协议 §2.4）。
	MaxPasswordBytes = 1024
	// ClockSkew 是 et 下界的余量：允许设备时钟最多慢 5 分钟（设备协议 §2.4、§2.6）。
	ClockSkew = 300 * time.Second
	// DefaultMaxTTL 是口令 et 最大有效期的默认值（产品可配置）。
	DefaultMaxTTL = 30 * 24 * time.Hour
	// MaxMaxTTL 是产品可配置的口令 et 最大有效期上限。
	MaxMaxTTL = 3650 * 24 * time.Hour
	// RegisterMaxTTL 是动态注册签名的 et 最大有效期（设备协议 §2.6）。
	RegisterMaxTTL = 600 * time.Second
)

const (
	version        = "1"
	method         = "hmacsha256"
	actionRegister = "register"
	pskLabel       = "iot-psk-v1"

	minNonceBytes = 8
	maxNonceBytes = 64
	maxETDigits   = 18 // int64 能表示的全部 18 位十进制数
)

// 解析与校验失败的原因。错误文本不含口令内容。
var (
	// ErrMalformed 表示口令不符合 §2.4 的格式：无法解码、超长、缺少必填键、已知键重复或取值格式不对。
	ErrMalformed = errors.New("devicesign: 口令格式不正确")
	// ErrUnsupported 表示签名版本 v、算法 m 或动作 a 的取值不受支持。
	ErrUnsupported = errors.New("devicesign: 不支持的签名版本、算法或动作")
	// ErrExpired 表示 et 早于当前时间减 ClockSkew（含相等）。
	ErrExpired = errors.New("devicesign: 口令已过期")
	// ErrExpiryTooFar 表示 et 晚于当前时间加最大有效期。
	ErrExpiryTooFar = errors.New("devicesign: 口令的过期时间超出允许的最大有效期")
	// ErrInvalidNonce 表示动态注册的随机串 n 不满足 ^[A-Za-z0-9_-]{8,64}$。
	ErrInvalidNonce = errors.New("devicesign: n 须为 8～64 个字母、数字或 _-")
)

// Password 是解析后的口令。格式化输出不含签名，仅动态注册可通过 RegisterSignature 取得转交验签的凭据。
type Password struct {
	// ExpireTime 是签名过期时间 et（Unix 秒）。
	ExpireTime int64
	// Register 表示动态注册口令（a=register）。
	Register bool
	// Nonce 是动态注册的随机串 n，一机一密口令为空。
	Nonce string

	et  string // et 的原文：待签名串使用口令中的原文，与取值逐字相同
	sig [sha256.Size]byte
}

// String 返回不含签名的说明：签名在 et 之前等同凭据，不得写入日志。
func (p Password) String() string {
	return "devicesign.Password{et=" + p.et + ", register=" + strconv.FormatBool(p.Register) + "}"
}

// GoString 与 String 相同，避免 %#v 输出签名。
func (p Password) GoString() string { return p.String() }

// Sign 计算一机一密签名 s（设备协议 §2.4）：HMAC-SHA256(secret, clientId\nusername\net) 的小写十六进制。
// 子设备签名（topo/add、combine/login）使用同一算法，clientID 与 username 都是子设备的 {pk}.{dn}。
func Sign(clientID, username string, et int64, secret []byte) string {
	return hex.EncodeToString(sum(secret, clientID, username, strconv.FormatInt(et, 10)))
}

// NewPassword 生成 MQTT CONNECT 的一机一密口令（设备协议 §2.4）。
func NewPassword(clientID, username string, et int64, secret []byte) string {
	return "v=" + version + "&et=" + strconv.FormatInt(et, 10) + "&m=" + method +
		"&s=" + Sign(clientID, username, et, secret)
}

// SignRegister 计算动态注册签名（设备协议 §2.6）：密钥为 productSecret，待签名串以 register 开头，
// 与一机一密签名互不通用。
func SignRegister(productKey, deviceName string, et int64, nonce string, productSecret []byte) string {
	return hex.EncodeToString(sum(productSecret, actionRegister, productKey, deviceName,
		strconv.FormatInt(et, 10), nonce))
}

// NewRegisterPassword 生成 MQTT 动态注册连接的口令（设备协议 §2.6.2）。nonce 不合法时返回 ErrInvalidNonce。
func NewRegisterPassword(productKey, deviceName string, et int64, nonce string, productSecret []byte) (string, error) {
	if !validNonce(nonce) {
		return "", ErrInvalidNonce
	}
	return "v=" + version + "&a=" + actionRegister + "&et=" + strconv.FormatInt(et, 10) + "&n=" + nonce +
		"&m=" + method + "&s=" + SignRegister(productKey, deviceName, et, nonce, productSecret), nil
}

// Parse 解析 MQTT CONNECT 的口令。键的顺序不限，未知键被忽略；已知键重复时返回 ErrMalformed，避免两端取到
// 不同的值。只检查格式，不校验签名与 et 窗口。
func Parse(password string) (Password, error) {
	if password == "" || len(password) > MaxPasswordBytes {
		return Password{}, ErrMalformed
	}
	q, err := url.ParseQuery(password)
	if err != nil {
		return Password{}, ErrMalformed
	}
	for _, k := range []string{"v", "a", "et", "n", "m", "s"} {
		if len(q[k]) > 1 {
			return Password{}, ErrMalformed
		}
	}
	if q.Has("a") && q.Get("a") != actionRegister {
		return Password{}, ErrUnsupported
	}
	return parseFields(q.Get("v"), q.Get("et"), q.Get("n"), q.Get("m"), q.Get("s"), q.Has("a"))
}

// parseFields 校验已拆分的口令或签名对象。只在 MQTT 入口做 URL 解码，JSON 中的签名字段使用原值。
func parseFields(v, et, nonce, m, s string, register bool) (Password, error) {
	if v == "" || et == "" || m == "" || s == "" {
		return Password{}, ErrMalformed
	}
	if v != version || m != method {
		return Password{}, ErrUnsupported
	}
	expiry, err := parseET(et)
	if err != nil {
		return Password{}, err
	}
	p := Password{Register: register, et: et, ExpireTime: expiry}
	if register {
		if !validNonce(nonce) {
			return Password{}, ErrMalformed
		}
		p.Nonce = nonce
	}
	if len(s) != hex.EncodedLen(len(p.sig)) {
		return Password{}, ErrMalformed
	}
	if _, err = hex.Decode(p.sig[:], []byte(s)); err != nil { // 大小写都接受（§2.4：比较前转为小写）
		return Password{}, ErrMalformed
	}
	return p, nil
}

// Verify 以常量时间比较一机一密签名（SEC-33）。动态注册口令或密钥为空时返回 false。
func Verify(p Password, clientID, username string, secret []byte) bool {
	if p.Register || len(secret) == 0 {
		return false
	}
	return hmac.Equal(p.sig[:], sum(secret, clientID, username, p.et))
}

// VerifyRegister 以常量时间比较动态注册签名。一机一密口令或密钥为空时返回 false。
func VerifyRegister(p Password, productKey, deviceName string, productSecret []byte) bool {
	if !p.Register || len(productSecret) == 0 {
		return false
	}
	return hmac.Equal(p.sig[:], sum(productSecret, actionRegister, productKey, deviceName, p.et, p.Nonce))
}

// CheckExpiry 判定 et 窗口 now − ClockSkew < et ≤ now + maxTTL（按秒比较）。一机一密口令的 maxTTL 取产品配置，
// 动态注册取 RegisterMaxTTL。
func CheckExpiry(et int64, now time.Time, maxTTL time.Duration) error {
	sec := now.Unix()
	switch {
	case et <= sec-int64(ClockSkew/time.Second):
		return ErrExpired
	case et > sec+int64(maxTTL/time.Second):
		return ErrExpiryTooFar
	default:
		return nil
	}
}

// DerivePSK 由 deviceSecret 派生 DTLS-PSK 的预共享密钥（设备协议 §2.9），返回 32 字节原始输出。
// identity 为 PSK Identity，即 {pk}.{dn}。
func DerivePSK(identity string, secret []byte) []byte {
	return sum(secret, pskLabel, identity)
}

// sum 以换行符连接 parts 并计算 HMAC-SHA256。各部分的字符集都不含换行符，拼接没有歧义。
func sum(key []byte, parts ...string) []byte {
	mac := hmac.New(sha256.New, key)
	for i, p := range parts {
		if i > 0 {
			mac.Write([]byte{'\n'})
		}
		mac.Write([]byte(p))
	}
	return mac.Sum(nil)
}

// parseET 解析 et：只接受十进制数字，不接受符号与空白。
func parseET(s string) (int64, error) {
	if len(s) > maxETDigits {
		return 0, ErrMalformed
	}
	var n int64
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return 0, ErrMalformed
		}
		n = n*10 + int64(s[i]-'0')
	}
	return n, nil
}

func validNonce(s string) bool {
	if len(s) < minNonceBytes || len(s) > maxNonceBytes {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}
