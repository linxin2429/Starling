package db

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
)

// ColumnKind 是可过滤列的类型，决定字面值的解析方式。
type ColumnKind int

// 可过滤列的类型。
const (
	ColText ColumnKind = iota + 1
	ColUUID
	ColTime
	ColBool
	ColInt
)

// FilterColumn 把 API 字段映射到列（白名单，动态排序列与过滤列只能来自这里，PG-39）。
type FilterColumn struct {
	// Name 为 SQL 列（可带表别名，也可以是只引用列的表达式）。
	Name string
	// Kind 为列类型。
	Kind ColumnKind
	// Values 非空时把 API 取值映射为存储值（如枚举 STATE_ACTIVE → active）；不在映射中的取值报错。
	Values map[string]string
}

// ApplyFilter 把过滤条件追加为参数化的 WHERE 条件（AND）。字段必须在 cols 中登记（列名只来自白名单，PG-39）；
// 值按列类型解析，非法时返回 field.filter 错误。前缀条件只允许 ColText 列，转义 LIKE 通配符后以 LIKE 'v%' 匹配。
// 条件本身不合法（前缀条件的 Op 不是 OpEq、Op 不是已定义的运算）属于调用方的编程错误，返回非 errorx 的错误
// （对外为服务内部错误），不生成查询条件。
func ApplyFilter(q *gorm.DB, conds []listing.FilterCondition, cols map[string]FilterColumn) (*gorm.DB, error) {
	for _, c := range conds {
		col, ok := cols[c.Field]
		if !ok {
			return q, listing.InvalidFilter("不支持按字段 " + c.Field + " 过滤")
		}
		op, err := filterOperator(c)
		if err != nil {
			return q, err
		}
		if c.Prefix {
			if col.Kind != ColText {
				return q, listing.InvalidFilter("字段 " + c.Field + " 不支持通配")
			}
			q = q.Where(col.Name+" LIKE ? ESCAPE '\\'", escapeLike(c.Value)+"%")
			continue
		}
		v, err := parseFilterValue(col, c.Value)
		if err != nil {
			return q, listing.InvalidFilter(fmt.Sprintf("字段 %s 的取值非法", c.Field))
		}
		q = q.Where(col.Name+" "+op+" ?", v)
	}
	return q, nil
}

// filterOperator 返回条件的比较运算符；前缀条件只能与 OpEq 组合，未定义的 Op 报错。
func filterOperator(c listing.FilterCondition) (string, error) {
	if c.Prefix && c.Op != listing.OpEq {
		return "", fmt.Errorf("db: 字段 %s 的前缀条件只能与 OpEq 组合，实际为 %d", c.Field, c.Op)
	}
	switch c.Op {
	case listing.OpEq:
		return "=", nil
	case listing.OpNe:
		return "<>", nil
	case listing.OpLt:
		return "<", nil
	case listing.OpLe:
		return "<=", nil
	case listing.OpGt:
		return ">", nil
	case listing.OpGe:
		return ">=", nil
	default:
		return "", fmt.Errorf("db: 字段 %s 的过滤运算 %d 未定义", c.Field, c.Op)
	}
}

func parseFilterValue(col FilterColumn, raw string) (any, error) {
	if col.Values != nil {
		v, ok := col.Values[raw]
		if !ok {
			return nil, fmt.Errorf("未知取值 %q", raw)
		}
		return v, nil
	}
	switch col.Kind {
	case ColUUID:
		return uuid.Parse(raw)
	case ColTime:
		return time.Parse(time.RFC3339Nano, raw)
	case ColBool:
		return strconv.ParseBool(raw)
	case ColInt:
		return strconv.ParseInt(raw, 10, 64)
	default:
		return raw, nil
	}
}

// escapeLike 转义 LIKE 的通配字符，前缀匹配只把末尾的 % 作为通配。
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

// ApplyOrder 应用排序（字段必须在 cols 中登记，否则返回 field.order_by 错误）；order 为空时使用 def；
// 最后总是追加 tiebreak 列升序，保证分页稳定。tiebreak 原样拼入 SQL，必须是代码中的常量列名（通常是带表别名的
// 主键列，如 "u.id"），不得来自请求（PG-39）。
func ApplyOrder(q *gorm.DB, order []listing.OrderField, cols map[string]FilterColumn, def []listing.OrderField,
	tiebreak string,
) (*gorm.DB, error) {
	if len(order) == 0 {
		order = def
	}
	for _, o := range order {
		col, ok := cols[o.Field]
		if !ok {
			return q, errorx.InvalidField("order_by", "不支持按字段 "+o.Field+" 排序")
		}
		dir := " ASC"
		if o.Desc {
			dir = " DESC"
		}
		q = q.Order(col.Name + dir)
	}
	return q.Order(tiebreak + " ASC"), nil
}

// ApplyPage 应用 offset 分页；Limit、Offset 为 0 时不加对应子句。
func ApplyPage(q *gorm.DB, p listing.Page) *gorm.DB {
	if p.Limit > 0 {
		q = q.Limit(int(p.Limit))
	}
	if p.Offset > 0 {
		q = q.Offset(int(p.Offset))
	}
	return q
}
