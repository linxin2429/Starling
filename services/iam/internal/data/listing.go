package data

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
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

// Column 把 API 字段映射到列（白名单，动态排序列与过滤列只能来自这里，PG-39）。
type Column struct {
	// Name 为 SQL 列（可带表别名）。
	Name string
	// Kind 为列类型。
	Kind ColumnKind
	// Values 非空时把 API 取值映射为存储值（如枚举 STATE_ACTIVE → active）；不在映射中的取值报错。
	Values map[string]string
}

// applyFilter 把过滤条件追加为参数化的 WHERE 条件（AND）。字段必须在 cols 中登记（列名只来自白名单，PG-39）；
// 值按列类型解析，非法时返回 field.filter 错误。
func applyFilter(q *gorm.DB, conds []biz.FilterCondition, cols map[string]Column) (*gorm.DB, error) {
	for _, c := range conds {
		col, ok := cols[c.Field]
		if !ok {
			return q, biz.InvalidField("filter", "不支持按字段 "+c.Field+" 过滤")
		}
		if c.Prefix {
			if col.Kind != ColText {
				return q, biz.InvalidField("filter", "字段 "+c.Field+" 不支持通配")
			}
			q = q.Where(col.Name+" LIKE ? ESCAPE '\\'", escapeLike(c.Value)+"%")
			continue
		}
		v, err := parseValue(col, c.Value)
		if err != nil {
			return q, biz.InvalidField("filter", fmt.Sprintf("字段 %s 的取值非法", c.Field))
		}
		q = q.Where(col.Name+" "+operator(c.Op)+" ?", v)
	}
	return q, nil
}

// operator 返回比较运算符。
func operator(op biz.FilterOp) string {
	switch op {
	case biz.OpNe:
		return "<>"
	case biz.OpLt:
		return "<"
	case biz.OpLe:
		return "<="
	case biz.OpGt:
		return ">"
	case biz.OpGe:
		return ">="
	default:
		return "="
	}
}

func parseValue(col Column, raw string) (any, error) {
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

// applyOrder 应用排序（字段必须在 cols 中登记）；最后总是追加 tiebreak 列保证分页稳定。
func applyOrder(q *gorm.DB, order []biz.OrderField, cols map[string]Column, def []biz.OrderField,
	tiebreak string,
) (*gorm.DB, error) {
	if len(order) == 0 {
		order = def
	}
	for _, o := range order {
		col, ok := cols[o.Field]
		if !ok {
			return q, biz.InvalidField("order_by", "不支持按字段 "+o.Field+" 排序")
		}
		dir := " ASC"
		if o.Desc {
			dir = " DESC"
		}
		q = q.Order(col.Name + dir)
	}
	return q.Order(tiebreak + " ASC"), nil
}

// applyPage 应用 offset 分页。
func applyPage(q *gorm.DB, p biz.Page) *gorm.DB {
	if p.Limit > 0 {
		q = q.Limit(int(p.Limit))
	}
	if p.Offset > 0 {
		q = q.Offset(int(p.Offset))
	}
	return q
}
