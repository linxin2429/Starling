package tdx

import (
	"strings"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/idgen"
)

// 标识符长度上限（字节）。列名、标签名、库名不超过 64 字节（TD-16）；
// 表名（含子表名）不超过 192 字节，为 TDengine 的表名上限。
const (
	MaxIdentLen     = 64
	MaxTableNameLen = 192
	// CompactIDLen 是紧凑形式 ID（32 位小写十六进制）的长度（TD-15）。
	CompactIDLen = 32
)

// ValidateIdent 校验库、超级表、列、标签名：只允许 [a-z][a-z0-9_]*，且不超过 MaxIdentLen 字节。
func ValidateIdent(name string) error {
	return validateName(name, MaxIdentLen)
}

// ValidateTableName 校验表名（含子表名）：只允许 [a-z][a-z0-9_]*，且不超过 MaxTableNameLen 字节。
func ValidateTableName(name string) error {
	return validateName(name, MaxTableNameLen)
}

func validateName(name string, maxLen int) error {
	if name == "" || len(name) > maxLen {
		return ErrInvalidIdentifier.WithMetadata("identifier", truncate(name, 80))
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z':
		case i > 0 && (c >= '0' && c <= '9' || c == '_'):
		default:
			return ErrInvalidIdentifier.WithMetadata("identifier", truncate(name, 80))
		}
	}
	return nil
}

// ValidateCompactID 校验 32 位小写十六进制形式的 ID（TD-15）。
func ValidateCompactID(id string) error {
	if len(id) != CompactIDLen {
		return ErrInvalidQuery.WithMessage("ID 必须为 32 位小写十六进制").WithMetadata("id", truncate(id, 80))
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return ErrInvalidQuery.WithMessage("ID 必须为 32 位小写十六进制").WithMetadata("id", truncate(id, 80))
		}
	}
	return nil
}

// SubTableName 返回子表名「{prefix}_{实体 ID 的 32 位十六进制}」（TD-14），例如 p_0190f3c25b7e7cc2a1f4d5e6f7a8b9c0。
// prefix 不含结尾下划线，须满足 ValidateIdent。
func SubTableName(prefix string, id uuid.UUID) (string, error) {
	if err := ValidateIdent(prefix); err != nil {
		return "", err
	}
	return prefix + "_" + idgen.Compact(id), nil
}

// quoteIdent 用反引号引用已校验的标识符，避免与关键字（如 usage、event）冲突。
func quoteIdent(name string) string {
	return "`" + name + "`"
}

// qualified 返回 `db`.`table` 形式的完整表名。
func qualified(db, table string) string {
	return quoteIdent(db) + "." + quoteIdent(table)
}

// quoteString 返回单引号字符串字面量：反斜杠与单引号均转义，并去除 NUL 字节。
func quoteString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '\'':
			b.WriteString(`\'`)
		case 0:
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// truncate 截断过长的字符串，避免把超长输入写入错误元数据。
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
