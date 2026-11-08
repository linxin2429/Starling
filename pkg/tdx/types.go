package tdx

import (
	"strconv"
	"strings"
)

// TDengine 的容量限制（TD-49）与平台的行长预算（TD-50）。
const (
	// MaxRowBytes 是 TDengine 单行长度上限（48KB）。
	MaxRowBytes = 48 * 1024
	// RowBudgetBytes 是平台为单个超级表列定义预留的预算（40KB），为 ts 等列与协议开销留出余量。
	RowBudgetBytes = 40 * 1024
	// MaxColumns 是单表列数上限（含标签）。
	MaxColumns = 4096
	// MaxTags 是标签数上限。
	MaxTags = 128
	// MaxTagBytes 是标签总长上限（16KB）。
	MaxTagBytes = 16 * 1024
	// MaxSQLBytes 是单条 SQL 长度上限（1MB）。
	MaxSQLBytes = 1024 * 1024
	// MaxVarcharLen 是单个 VARCHAR / VARBINARY 列允许声明的最大字节数（受单行上限约束）。
	MaxVarcharLen = 16 * 1024
)

// Kind 是平台使用的 TDengine 列类型。
type Kind int

// 平台使用的列类型；NCHAR、JSON 列被规范禁止（TD-18、TD-19），因此不提供。
const (
	KindInvalid Kind = iota
	KindTimestamp
	KindBool
	KindInt
	KindBigInt
	KindFloat
	KindDouble
	KindVarchar
	KindVarbinary
)

var kindNames = map[Kind]string{
	KindTimestamp: "TIMESTAMP",
	KindBool:      "BOOL",
	KindInt:       "INT",
	KindBigInt:    "BIGINT",
	KindFloat:     "FLOAT",
	KindDouble:    "DOUBLE",
	KindVarchar:   "VARCHAR",
	KindVarbinary: "VARBINARY",
}

var fixedBytes = map[Kind]int{
	KindTimestamp: 8,
	KindBool:      1,
	KindInt:       4,
	KindBigInt:    8,
	KindFloat:     4,
	KindDouble:    8,
}

// String 返回类型名。
func (k Kind) String() string {
	if s, ok := kindNames[k]; ok {
		return s
	}
	return "INVALID"
}

// ColumnType 是列类型及其长度（仅 VARCHAR / VARBINARY 有长度）。
type ColumnType struct {
	Kind   Kind
	Length int
}

// 常用的定长类型。
var (
	TypeTimestamp = ColumnType{Kind: KindTimestamp}
	TypeBool      = ColumnType{Kind: KindBool}
	TypeInt       = ColumnType{Kind: KindInt}
	TypeBigInt    = ColumnType{Kind: KindBigInt}
	TypeFloat     = ColumnType{Kind: KindFloat}
	TypeDouble    = ColumnType{Kind: KindDouble}
)

// Varchar 返回 VARCHAR(n) 类型，n 按 UTF-8 字节计。
func Varchar(n int) ColumnType { return ColumnType{Kind: KindVarchar, Length: n} }

// Varbinary 返回 VARBINARY(n) 类型。
func Varbinary(n int) ColumnType { return ColumnType{Kind: KindVarbinary, Length: n} }

// IsVar 表示是否为变长类型。
func (t ColumnType) IsVar() bool { return t.Kind == KindVarchar || t.Kind == KindVarbinary }

// Validate 校验类型合法：类型已知，变长类型长度在 [1, MaxVarcharLen]。
func (t ColumnType) Validate() error {
	if _, ok := kindNames[t.Kind]; !ok {
		return ErrInvalidSchema.WithMessage("未知的列类型")
	}
	if t.IsVar() && (t.Length < 1 || t.Length > MaxVarcharLen) {
		return ErrInvalidSchema.WithMessagef("变长列长度必须在 1 到 %d 之间", MaxVarcharLen).
			WithMetadata("length", strconv.Itoa(t.Length))
	}
	if !t.IsVar() && t.Length != 0 {
		return ErrInvalidSchema.WithMessage("定长类型不能指定长度")
	}
	return nil
}

// SQL 返回 DDL 中的类型写法，例如 INT、VARCHAR(64)。
func (t ColumnType) SQL() string {
	if t.IsVar() {
		return t.Kind.String() + "(" + strconv.Itoa(t.Length) + ")"
	}
	return t.Kind.String()
}

// Bytes 返回该列在行长预算中占用的字节数：定长类型按字节数，变长类型按 n + 2（TD-50）。
func (t ColumnType) Bytes() int {
	if t.IsVar() {
		return t.Length + 2
	}
	return fixedBytes[t.Kind]
}

// String 返回类型写法，等同 SQL。
func (t ColumnType) String() string { return t.SQL() }

// ParseColumnType 解析 DESCRIBE 输出的类型名与长度，例如 ("VARCHAR", 32)。
func ParseColumnType(name string, length int) (ColumnType, error) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "TIMESTAMP":
		return TypeTimestamp, nil
	case "BOOL":
		return TypeBool, nil
	case "INT":
		return TypeInt, nil
	case "BIGINT":
		return TypeBigInt, nil
	case "FLOAT":
		return TypeFloat, nil
	case "DOUBLE":
		return TypeDouble, nil
	case "VARCHAR", "BINARY":
		return Varchar(length), nil
	case "VARBINARY":
		return Varbinary(length), nil
	default:
		return ColumnType{}, ErrInvalidSchema.WithMessage("平台不支持的列类型").WithMetadata("type", truncate(name, 40))
	}
}

// 物模型（TSL）数据类型，取值与物模型定义一致。
const (
	TSLInt    = "int"
	TSLLong   = "long"
	TSLFloat  = "float"
	TSLDouble = "double"
	TSLBool   = "bool"
	TSLEnum   = "enum"
	TSLDate   = "date"
	TSLText   = "text"
)

// FromTSL 按 TD-17 把物模型类型映射为列类型：int→INT、long→BIGINT、float→FLOAT、double→DOUBLE、
// bool→BOOL、enum→INT、date→BIGINT（UTC 毫秒）、text→VARCHAR(maxLen)。
// struct 需由调用方展开为多列，array 写入 prop_ext，二者都不在本函数的处理范围内。
func FromTSL(tslType string, maxLen int) (ColumnType, error) {
	var t ColumnType
	switch tslType {
	case TSLInt, TSLEnum:
		t = TypeInt
	case TSLLong, TSLDate:
		t = TypeBigInt
	case TSLFloat:
		t = TypeFloat
	case TSLDouble:
		t = TypeDouble
	case TSLBool:
		t = TypeBool
	case TSLText:
		t = Varchar(maxLen)
	default:
		return ColumnType{}, ErrInvalidSchema.WithMessage("无法映射的物模型类型").WithMetadata("tsl_type", truncate(tslType, 40))
	}
	if err := t.Validate(); err != nil {
		return ColumnType{}, err
	}
	return t, nil
}

// Column 是超级表的一列或一个标签。
type Column struct {
	// Name 是列名，满足 ValidateIdent。
	Name string
	// Type 是列类型。
	Type ColumnType
	// PrimaryKey 表示复合主键的第二列（仅允许出现在第二列，类型为 INT、BIGINT 或 VARCHAR）。
	PrimaryKey bool
}

// RowBytes 返回列定义合计占用的字节数（按 ColumnType.Bytes 计算）。
func RowBytes(cols []Column) int {
	n := 0
	for _, c := range cols {
		n += c.Type.Bytes()
	}
	return n
}

// CheckBudget 按 TD-49、TD-50 校验超级表的列与标签：列定义合计小于 RowBudgetBytes；
// 列数（含标签）不超过 MaxColumns；标签不超过 MaxTags 个且合计不超过 MaxTagBytes。
func CheckBudget(cols, tags []Column) error {
	if rb := RowBytes(cols); rb >= RowBudgetBytes {
		return ErrRowBudgetExceeded.WithMessagef("列定义合计 %d 字节，超出预算 %d 字节", rb, RowBudgetBytes).
			WithMetadata("row_bytes", strconv.Itoa(rb), "budget_bytes", strconv.Itoa(RowBudgetBytes))
	}
	if n := len(cols) + len(tags); n > MaxColumns {
		return ErrRowBudgetExceeded.WithMessagef("列数（含标签）%d 超过上限 %d", n, MaxColumns).
			WithMetadata("columns", strconv.Itoa(n))
	}
	if len(tags) > MaxTags {
		return ErrRowBudgetExceeded.WithMessagef("标签数 %d 超过上限 %d", len(tags), MaxTags).
			WithMetadata("tags", strconv.Itoa(len(tags)))
	}
	if tb := RowBytes(tags); tb > MaxTagBytes {
		return ErrRowBudgetExceeded.WithMessagef("标签合计 %d 字节，超过上限 %d 字节", tb, MaxTagBytes).
			WithMetadata("tag_bytes", strconv.Itoa(tb))
	}
	return nil
}
