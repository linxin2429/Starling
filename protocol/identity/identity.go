// Package identity 是设备侧的身份规则（设备协议 §2.1）：productKey、deviceName 的字符集与长度，以及 ClientId
// （与 Username 相同）{productKey}.{deviceName} 的生成与解析。device、connector、SDK 与模拟器共用。
package identity

import (
	"errors"
	"strings"
)

// 身份标识的长度上限（设备协议 §2.1）。
const (
	// MinProductKeyBytes 是 productKey 的最小长度。
	MinProductKeyBytes = 8
	// MaxProductKeyBytes 是 productKey 的最大长度。
	MaxProductKeyBytes = 32
	// MinDeviceNameBytes 是 deviceName 的最小长度。
	MinDeviceNameBytes = 4
	// MaxDeviceNameBytes 是 deviceName 的最大长度。
	MaxDeviceNameBytes = 64
)

// 校验失败的原因。错误文本不含输入值。
var (
	// ErrInvalidProductKey 表示 productKey 不满足 ^[A-Za-z0-9]{8,32}$。
	ErrInvalidProductKey = errors.New("identity: productKey 须为 8～32 位字母或数字")
	// ErrInvalidDeviceName 表示 deviceName 不满足 ^[A-Za-z0-9_@:-]{4,64}$。
	ErrInvalidDeviceName = errors.New("identity: deviceName 须为 4～64 个字母、数字或 _@:-")
	// ErrInvalidDeviceNamePrefix 表示 deviceName 前缀不是 1～64 个 deviceName 允许的字符。
	ErrInvalidDeviceNamePrefix = errors.New("identity: deviceName 前缀须为 1～64 个字母、数字或 _@:-")
	// ErrInvalidClientID 表示 ClientId 不是 {productKey}.{deviceName}。
	ErrInvalidClientID = errors.New("identity: ClientId 须为 {productKey}.{deviceName}")
)

// ValidateProductKey 校验 productKey：^[A-Za-z0-9]{8,32}$。
func ValidateProductKey(pk string) error {
	if len(pk) < MinProductKeyBytes || len(pk) > MaxProductKeyBytes {
		return ErrInvalidProductKey
	}
	for i := 0; i < len(pk); i++ {
		if !isAlnum(pk[i]) {
			return ErrInvalidProductKey
		}
	}
	return nil
}

// ValidateDeviceName 校验 deviceName：^[A-Za-z0-9_@:-]{4,64}$（大小写敏感）。字符集不含 .、/、+、#、$ 与空白，
// 可以安全拼入 Topic 与 ClientId。
func ValidateDeviceName(dn string) error {
	if len(dn) < MinDeviceNameBytes || !deviceNameChars(dn) {
		return ErrInvalidDeviceName
	}
	return nil
}

// ValidateDeviceNamePrefix 校验 deviceName 的前缀（检索 DSL 的前缀匹配）：1～64 个 deviceName 允许的字符。
func ValidateDeviceNamePrefix(p string) error {
	if p == "" || !deviceNameChars(p) {
		return ErrInvalidDeviceNamePrefix
	}
	return nil
}

// ClientID 返回 ClientId（也是 Username）{pk}.{dn}；调用方负责传入合法的两段。
func ClientID(pk, dn string) string { return pk + "." + dn }

// ParseClientID 把 {pk}.{dn} 拆为两段并分别校验；两段都不含 .，因此按第一个 . 拆分没有歧义。
// 任一段不合法时返回 ErrInvalidClientID。
func ParseClientID(s string) (pk, dn string, err error) {
	pk, dn, ok := strings.Cut(s, ".")
	if !ok || ValidateProductKey(pk) != nil || ValidateDeviceName(dn) != nil {
		return "", "", ErrInvalidClientID
	}
	return pk, dn, nil
}

func deviceNameChars(s string) bool {
	if len(s) > MaxDeviceNameBytes {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case isAlnum(c), c == '_', c == '@', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

func isAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}
