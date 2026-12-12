// Package listing 定义管理列表的查询参数（offset 分页、AIP-160 过滤子集、AIP-132 排序），并解析 filter 与 order_by。
//
// 本包是纯工具包，只依赖 pkg/errorx，biz 可以引用（LAY-22）：biz 的仓储端口以 Query 描述列表查询，service 用
// ParseFilter / ParseOrderBy 解析请求，data 用 pkg/db 的 ApplyFilter / ApplyOrder / ApplyPage 把它们转换为参数化 SQL。
package listing

import "github.com/linxin2429/Starling/pkg/errorx"

// Page 是列表分页参数（offset 分页，管理列表）。
type Page struct {
	// Offset 为起始偏移。
	Offset int64
	// Limit 为本次读取的条数（通常比页大小多 1，用于判断是否还有下一页）。
	Limit int32
}

// FilterOp 是过滤比较运算（AIP-160 子集）。
type FilterOp int

// 过滤比较运算。
const (
	OpEq FilterOp = iota + 1
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
)

// FilterCondition 是一个过滤条件：字段 op 值。多个条件之间为 AND。
type FilterCondition struct {
	// Field 为字段名（API 字段名，lower_snake_case），由各列表方法的白名单映射到列。
	Field string
	// Op 为比较运算。
	Op FilterOp
	// Value 为字面值（字符串形式，由映射按列类型解析）。
	Value string
	// Prefix 为 true 表示前缀匹配（字符串值以 * 结尾，只能与 OpEq 组合）。
	Prefix bool
}

// OrderField 是排序字段。
type OrderField struct {
	// Field 为字段名（API 字段名），由白名单映射到列。
	Field string
	// Desc 为 true 时降序。
	Desc bool
}

// Query 是管理列表的通用查询参数。
type Query struct {
	// Filter 为过滤条件（AND）。
	Filter []FilterCondition
	// OrderBy 为排序字段；为空时使用各列表的默认排序。
	OrderBy []OrderField
	// Page 为分页。
	Page Page
}

// InvalidFilter 返回 filter 非法的错误（errorx.InvalidField，metadata field.filter 为 message），供调用方在
// ParseFilter 之后做字段级校验时使用。
func InvalidFilter(message string) *errorx.Error { return errorx.InvalidField("filter", message) }
