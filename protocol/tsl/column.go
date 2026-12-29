package tsl

import (
	"errors"
	"fmt"
	"strings"
)

// 存储常量，与 pkg/tdx 的 RowBudgetBytes、MaxColumns 一致（product 的对照测试保证）。
const (
	// RowBudgetBytes 是行长预算：TimestampBytes + Σ 累积列字节数必须小于它。
	RowBudgetBytes = 40 * 1024
	// MaxColumns 是超级表列数上限（含 ts 与标签）。
	MaxColumns = 4096
	// TimestampBytes 是首列 ts 的字节数。
	TimestampBytes = 8
	// TagColumns 是标签数（tenant_id、product_id、device_id）。
	TagColumns = 3
	// 镜像固定列为 ts、mid、receive_time、source_partition、source_seq。
	mirrorFixedColumns = 5
	// MaxColumnNameLen 是列名的长度上限（字节）。
	MaxColumnNameLen = 64
	// DefaultTextExtThreshold 是 text 写入 prop_ext 的默认扩展阈值（字节）：max_length 超过它的 text 写入 prop_ext。
	DefaultTextExtThreshold = 1024
	// MaxExtProperties 是累积 prop_ext 属性数（含已废弃）的上限。
	MaxExtProperties = 1000
	// MaxLedgerBytes 是台账序列化后的上限。
	MaxLedgerBytes = 2 << 20
)

// 列名与标识符的错误。
var (
	// ErrInvalidIdentifier 表示标识符不满足定义期规则（字母开头，只含字母、数字与单个下划线，不以下划线结尾，≤ 64 字节）。
	ErrInvalidIdentifier = errors.New("tsl: 标识符不合法")
	// ErrColumnNameTooLong 表示展开后的列名超过 MaxColumnNameLen。
	ErrColumnNameTooLong = errors.New("tsl: 列名超过 64 字节")
)

// ColumnName 返回属性（或 struct 属性的字段）对应的列名：c_{prop}、c_{prop}__{field}、c_{mod}__{prop}、
// c_{mod}__{prop}__{field}，全部小写（TD-12、TD-16）。propertyID 为 identifier 或 module:identifier，field 为空表示
// 属性本身。各段不满足标识符规则时返回 ErrInvalidIdentifier，结果超过 64 字节时返回 ErrColumnNameTooLong。
func ColumnName(propertyID, field string) (string, error) {
	segs := strings.Split(propertyID, ":")
	if len(segs) > 2 {
		return "", fmt.Errorf("%w: 属性标识 %q 含多个冒号", ErrInvalidIdentifier, propertyID)
	}
	if field != "" {
		segs = append(segs, field)
	}
	for _, s := range segs {
		if !isIdentifier(s) {
			return "", fmt.Errorf("%w: %q", ErrInvalidIdentifier, s)
		}
	}
	name := columnName(segs...)
	if len(name) > MaxColumnNameLen {
		return "", fmt.Errorf("%w: %s", ErrColumnNameTooLong, name)
	}
	return name, nil
}

// columnName 拼接列名，不做校验。
func columnName(segs ...string) string {
	var b strings.Builder
	b.WriteString("c_")
	for i, s := range segs {
		if i > 0 {
			b.WriteString("__")
		}
		b.WriteString(strings.ToLower(s))
	}
	return b.String()
}

// isIdentifier 判断 s 满足 ^[A-Za-z][A-Za-z0-9]*(_[A-Za-z0-9]+)*$ 且不超过 MaxIdentifierLen 字节。
func isIdentifier(s string) bool {
	if s == "" || len(s) > MaxIdentifierLen || !isLetter(s[0]) || s[len(s)-1] == '_' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		switch {
		case isLetter(c) || isDigit(c):
		case c == '_':
			if s[i-1] == '_' {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func isLetter(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// ColumnType 是属性列的类型；取值与 storage.proto 的 StorageColumn.ColumnType 一致。
type ColumnType int

// 列类型（TD-17）：bool→BOOL，int、enum→INT，long、date→BIGINT，float→FLOAT，double→DOUBLE，按列存储的 text→VARCHAR。
const (
	ColumnBool ColumnType = iota + 1
	ColumnInt
	ColumnBigInt
	ColumnFloat
	ColumnDouble
	ColumnVarchar
)

var columnTypeNames = map[ColumnType]string{
	ColumnBool: "bool", ColumnInt: "int", ColumnBigInt: "bigint",
	ColumnFloat: "float", ColumnDouble: "double", ColumnVarchar: "varchar",
}

// String 返回小写类型名（台账 JSON 中的取值），未知类型返回空串。
func (t ColumnType) String() string { return columnTypeNames[t] }

// ColumnBytes 返回列在行长预算中占用的字节数：BOOL 1、INT / FLOAT 4、BIGINT / DOUBLE 8、VARCHAR(n) n + 2，
// 与 pkg/tdx.ColumnType.Bytes 同口径；未知类型返回 0。
func ColumnBytes(t ColumnType, length int) int {
	switch t {
	case ColumnBool:
		return 1
	case ColumnInt, ColumnFloat:
		return 4
	case ColumnBigInt, ColumnDouble:
		return 8
	case ColumnVarchar:
		return length + 2
	default:
		return 0
	}
}

// columnTypeOf 返回标量类型对应的列类型；非标量返回 0。
func columnTypeOf(t Type) ColumnType {
	switch t {
	case TypeBool:
		return ColumnBool
	case TypeInt, TypeEnum:
		return ColumnInt
	case TypeLong, TypeDate:
		return ColumnBigInt
	case TypeFloat:
		return ColumnFloat
	case TypeDouble:
		return ColumnDouble
	case TypeText:
		return ColumnVarchar
	default:
		return 0
	}
}

// Column 是一个累积存储列。
type Column struct {
	Name string
	Type ColumnType
	// Length 是 VARCHAR 的宽度（历史最大值），其他类型为 0。
	Length int
	// FirstVersion 是首次出现该列的物模型版本号。
	FirstVersion int64
	// Deprecated 表示该列对应的属性或字段已在最新版本中删除（列保留并继续占用预算）。
	Deprecated bool
}

// ExtEncoding 是 prop_ext.value 中取值的编码；取值与 storage.proto 的 ExtProperty.Encoding 一致。
type ExtEncoding int

// 取值编码。
const (
	// ExtText 是原始 UTF-8 文本（text 属性）。
	ExtText ExtEncoding = iota + 1
	// ExtJSON 是规范化后的紧凑 JSON（struct、array 属性）。
	ExtJSON
)

var extEncodingNames = map[ExtEncoding]string{ExtText: "text", ExtJSON: "json"}

// String 返回 text 或 json，未知取值返回空串。
func (e ExtEncoding) String() string { return extEncodingNames[e] }

// ExtProperty 是一个写入 prop_ext 的属性。
type ExtProperty struct {
	// Identifier 是 identifier 或 module:identifier（保留大小写）。
	Identifier string
	Encoding   ExtEncoding
}
