package catalog

import (
	"strings"
	"unicode/utf8"

	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/protocol/identity"
)

// 动态组只能使用随目录顺序复制的稳定字段。运算符与设备查询的缺值语义一致。
func parseGroup(raw string) *dsl.Filter {
	eq := []dsl.Op{dsl.OpEq, dsl.OpNe}
	result, err := dsl.Parse(raw, &dsl.Schema{Fields: []dsl.Field{
		{Name: "name", Type: dsl.TypeUUID, Ops: eq, Collection: "devices"},
		{Name: "device_name", Type: dsl.TypeText, Ops: eq, Prefix: true, Validate: func(v dsl.Value) bool {
			if v.Prefix {
				return identity.ValidateDeviceNamePrefix(v.Text) == nil
			}
			return identity.ValidateDeviceName(v.Text) == nil
		}},
		{Name: "product_key", Type: dsl.TypeText, Ops: eq, Validate: func(v dsl.Value) bool {
			return identity.ValidateProductKey(v.Text) == nil
		}},
		{
			Name: "display_name", Type: dsl.TypeText, Ops: []dsl.Op{dsl.OpEq},
			Prefix: true, Validate: func(v dsl.Value) bool {
				return utf8.RuneCountInString(v.Text) <= 64
			},
		},
		{Name: "department", Type: dsl.TypeUUID, Ops: eq, Collection: "departments"},
		{
			Name: "tags", Type: dsl.TypeText, Ops: []dsl.Op{dsl.OpEq, dsl.OpNe, dsl.OpHas},
			DynamicKey: true, AllowAny: true,
		},
	}})
	if err != nil {
		return nil
	}
	return result
}

func matchGroup(e dsl.Expr, id string, m Metadata) bool {
	switch x := e.(type) {
	case *dsl.And:
		return matchGroup(x.Left, id, m) && matchGroup(x.Right, id, m)
	case *dsl.Or:
		return matchGroup(x.Left, id, m) || matchGroup(x.Right, id, m)
	case *dsl.Not:
		return !matchGroup(x.X, id, m)
	case *dsl.Compare:
		return compare(x, id, m)
	default:
		return false
	}
}

// 标签不存在时 != 成立，:* 不成立。空部门沿用设备库 IS DISTINCT FROM 的二值语义。
func compare(x *dsl.Compare, id string, m Metadata) bool {
	var value string
	exists := true
	switch x.Field {
	case "name":
		value = "devices/" + id
	case "device_name":
		value = m.DeviceName
	case "display_name":
		value = m.DisplayName
	case "department":
		value = "departments/" + m.DepartmentID
		exists = m.DepartmentID != ""
	case "product_key":
		value = m.ProductKey
	case "tags":
		value, exists = m.Tags[x.Key]
	default:
		return false
	}
	if x.Op == dsl.OpHas {
		return exists
	}
	if x.Value.Prefix {
		return exists && strings.HasPrefix(value, x.Value.Text)
	}
	equal := exists && value == x.Value.Text
	return equal != (x.Op == dsl.OpNe)
}

// filterIndex 在一次追赶内按稳定字段及标签键反查受影响的动态组。
type filterIndex struct {
	filters map[string]*dsl.Filter
	fields  map[string]map[string]bool
}

func (f *filterIndex) install(id string, m Metadata) {
	if old := f.filters[id]; old != nil {
		f.index(id, old, false)
	}
	delete(f.filters, id)
	if !m.Dynamic {
		return
	}
	if filter := parseGroup(m.Filter); filter != nil {
		f.filters[id] = filter
		f.index(id, filter, true)
	}
}

func (f *filterIndex) index(id string, filter *dsl.Filter, add bool) {
	dsl.Walk(filter.Root, func(e dsl.Expr) bool {
		c, ok := e.(*dsl.Compare)
		if !ok {
			return true
		}
		key := c.Field
		if key == "tags" {
			key += "." + c.Key
		}
		if add {
			remember(f.fields, key, id)
		} else {
			delete(f.fields[key], id)
		}
		return true
	})
}

func (f *filterIndex) affected(old, next Metadata) map[string]bool {
	result := make(map[string]bool)
	include := func(key string) {
		for group := range f.fields[key] {
			result[group] = true
		}
	}
	if old.DeviceName != next.DeviceName {
		include("device_name")
	}
	if old.ProductKey != next.ProductKey {
		include("product_key")
	}
	if old.DisplayName != next.DisplayName {
		include("display_name")
	}
	if old.DepartmentID != next.DepartmentID {
		include("department")
	}
	for key, v := range next.Tags {
		if prior, ok := old.Tags[key]; !ok || prior != v {
			include("tags." + key)
		}
	}
	for key := range old.Tags {
		if _, ok := next.Tags[key]; !ok {
			include("tags." + key)
		}
	}
	return result
}
