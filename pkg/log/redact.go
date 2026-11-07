package log

import (
	"log/slog"
	"unicode/utf8"
)

// Secret 是需要在日志中隐藏的字符串（口令、令牌、密钥等），输出恒为 "******"。
//
//	logger.Info("连接数据库", "password", log.Secret(pwd))
type Secret string

// LogValue 实现 slog.LogValuer，始终输出掩码。
func (Secret) LogValue() slog.Value { return slog.StringValue("******") }

// String 实现 fmt.Stringer，防止被 %v 意外打印。
func (Secret) String() string { return "******" }

// Mask 对个人信息做部分掩码，保留首尾各 keep 个字符，例如手机号 13812345678 → 138*****678。
// 字符串长度不足 2*keep+1 时整体掩码。
func Mask(s string, keep int) string {
	n := utf8.RuneCountInString(s)
	if keep < 0 {
		keep = 0
	}
	if n <= 2*keep {
		return repeatStar(n)
	}
	runes := []rune(s)
	return string(runes[:keep]) + repeatStar(n-2*keep) + string(runes[n-keep:])
}

func repeatStar(n int) string {
	if n <= 0 {
		return ""
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = '*'
	}
	return string(b)
}
