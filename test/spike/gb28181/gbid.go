package gb28181

import (
	"errors"
	"fmt"
	"strconv"
)

// GB28181 编码与 SSRC 相关常量。
const (
	// IDLength 是国标编码的长度（GB/T 28181 附录 D：中心编码 8 位 + 行业编码 2 位 + 类型编码 3 位 + 网络标识 1 位 + 序号 6 位）。
	IDLength = 20
	// RealmLength 是 SIP 域（中心编码 + 行业编码）的长度。
	RealmLength = 10
	// SSRCLength 是十进制 SSRC 的长度（GB/T 28181 附录 G）。
	SSRCLength = 10

	ssrcSeqModulo = 10000
)

// 常用的设备类型编码（编码第 11～13 位）。
const (
	// TypeIPC 网络摄像机（IPC）。
	TypeIPC = 132
	// TypeVideoChannel 视频通道（NVR 下挂的通道也使用该类型）。
	TypeVideoChannel = 131
	// TypeNVR 网络硬盘录像机（NVR）。
	TypeNVR = 118
	// TypeSIPServer 中心信令控制服务器（平台）。
	TypeSIPServer = 200
)

// ErrInvalidID 表示国标编码格式不合法。
var ErrInvalidID = errors.New("gb28181: invalid id")

// ErrInvalidSSRC 表示 SSRC 格式不合法。
var ErrInvalidSSRC = errors.New("gb28181: invalid ssrc")

// ValidateID 校验国标编码：必须是 20 位十进制数字。
func ValidateID(id string) error {
	if len(id) != IDLength || !allDigits(id) {
		return fmt.Errorf("%w: %q", ErrInvalidID, id)
	}
	return nil
}

// ValidateRealm 校验 SIP 域：必须是 10 位十进制数字。
func ValidateRealm(realm string) error {
	if len(realm) != RealmLength || !allDigits(realm) {
		return fmt.Errorf("%w: realm %q", ErrInvalidID, realm)
	}
	return nil
}

// TypeCode 返回国标编码中的类型编码（第 11～13 位）。
func TypeCode(id string) (int, error) {
	if err := ValidateID(id); err != nil {
		return 0, err
	}
	code, err := strconv.Atoi(id[10:13])
	if err != nil {
		return 0, fmt.Errorf("%w: %q", ErrInvalidID, id)
	}
	return code, nil
}

// RealmOf 返回国标编码对应的 SIP 域（前 10 位）。
func RealmOf(id string) (string, error) {
	if err := ValidateID(id); err != nil {
		return "", err
	}
	return id[:RealmLength], nil
}

// NewSSRC 按 GB/T 28181 附录 G 生成十进制 SSRC：
// 第 1 位 0 表示实时流、1 表示历史流；第 2～6 位取 SIP 域的第 4～8 位；后 4 位为流水号（对 10000 取模）。
func NewSSRC(history bool, realm string, seq uint32) (string, error) {
	if err := ValidateRealm(realm); err != nil {
		return "", err
	}
	flag := '0'
	if history {
		flag = '1'
	}
	return fmt.Sprintf("%c%s%04d", flag, realm[3:8], seq%ssrcSeqModulo), nil
}

// ParseSSRC 把十进制 SSRC 字符串解析为 RTP 头中的 32 位 SSRC。
// 规范要求 10 位，但大量设备会省略前导 0，这里接受 1～10 位数字。
func ParseSSRC(s string) (uint32, error) {
	if s == "" || len(s) > SSRCLength || !allDigits(s) {
		return 0, fmt.Errorf("%w: %q", ErrInvalidSSRC, s)
	}
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: %q", ErrInvalidSSRC, s)
	}
	return uint32(v), nil
}

// StreamIDFromSSRC 返回 ZLMediaKit 约定的流 ID：SSRC 的 8 位大写十六进制。
// 与 ZLM 单端口复用模式下自动生成的流 ID 一致，便于两种收流模式共用同一套命名。
func StreamIDFromSSRC(ssrc uint32) string {
	return fmt.Sprintf("%08X", ssrc)
}

func allDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
