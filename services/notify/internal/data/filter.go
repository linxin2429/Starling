package data

import (
	"maps"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/dsl"
)

func schema(columns map[string]db.FilterColumn) *dsl.Schema {
	spec := &dsl.Schema{Fields: make([]dsl.Field, 0, len(columns))}
	for key, col := range columns {
		field := dsl.Field{Name: key, Ops: []dsl.Op{dsl.OpEq, dsl.OpNe}}
		switch {
		case col.Values != nil:
			field.Type = dsl.TypeEnum
			field.Enum = slices.Sorted(maps.Keys(col.Values))
		case col.Kind == db.ColBool:
			field.Type = dsl.TypeEnum
			field.Enum = []string{"true", "false"}
		case col.Kind == db.ColUUID:
			field.Type = dsl.TypeUUID
			if key == "route" {
				field.Collection = "notificationRoutes"
			}
		case col.Kind == db.ColTime:
			field.Type = dsl.TypeTime
			field.Ops = append(field.Ops, dsl.OpLt, dsl.OpLe, dsl.OpGt, dsl.OpGe)
		default:
			field.Type = dsl.TypeText
			field.Prefix = key == "display_name"
		}
		spec.Fields = append(spec.Fields, field)
	}
	return spec
}

// filtered 仅由白名单生成标识符和运算符，值全部作为绑定参数交给驱动。
func filtered(q *gorm.DB, filter string, columns map[string]db.FilterColumn) (*gorm.DB, error) {
	parsed, err := dsl.Parse(filter, schema(columns))
	if err != nil {
		return nil, listing.InvalidFilter("表达式或字段不受支持")
	}
	if parsed == nil {
		return q, nil
	}
	args := make([]any, 0, parsed.Comparisons)
	expr := condition(parsed.Root, columns, &args)
	return q.Where("("+expr+")", args...), nil
}

func condition(e dsl.Expr, cols map[string]db.FilterColumn, args *[]any) string {
	switch c := e.(type) {
	case *dsl.And:
		return "(" + condition(c.Left, cols, args) + " AND " + condition(c.Right, cols, args) + ")"
	case *dsl.Or:
		return "(" + condition(c.Left, cols, args) + " OR " + condition(c.Right, cols, args) + ")"
	case *dsl.Not:
		return "NOT (" + condition(c.X, cols, args) + ")"
	case *dsl.Compare:
		col := cols[c.Field]
		v := c.Value.Text
		if c.Value.Prefix {
			escape := strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")
			*args = append(*args, escape.Replace(v)+"%")
			return col.Name + " LIKE ? ESCAPE '!'"
		}
		if col.Values != nil {
			v = col.Values[v]
		}
		if c.Field == "route" {
			v = strings.TrimPrefix(v, "notificationRoutes/")
		}
		*args = append(*args, v)
		return col.Name + " " + c.Op.String() + " ?"
	default:
		return "false"
	}
}
