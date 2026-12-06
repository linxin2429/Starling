package tsl

import (
	"fmt"
	"strconv"
)

// Parse 严格解析不受信的 TSL JSON 文档（导入、种子模板）：只接受 SchemaV1，拒绝未知字段、重复键、超过
// MaxDocumentBytes 的文档与超过 MaxDepth 的嵌套，解析后执行 Validate。失败返回 *ValidationError；
// 不支持的 schema、数据类型或枚举取值同时满足 errors.Is(err, ErrUnsupported)。
func Parse(doc []byte) (*Model, error) {
	return parse(doc, true)
}

// ParseCanonical 宽容解析 product 产出的规范文档（库内回读、ResolveThingModel 的调用方、SDK 与模拟器）：
// 忽略未知的对象字段，其余限制与 Parse 相同；schema、数据类型或枚举取值未知时返回满足
// errors.Is(err, ErrUnsupported) 的 *ValidationError，不静默放行。
func ParseCanonical(doc []byte) (*Model, error) {
	return parse(doc, false)
}

func parse(doc []byte, strict bool) (*Model, error) {
	root, is := parseTree(doc)
	if is != nil {
		return nil, &ValidationError{Issues: []Issue{*is}}
	}
	d := &mapper{strict: strict}
	m := d.model(root)
	if d.fail != nil {
		return nil, &ValidationError{Issues: []Issue{*d.fail}}
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return m, nil
}

// mapper 把语法树映射为 Model：键名大小写敏感；遇到第一个问题即停止。
type mapper struct {
	strict bool
	fail   *Issue
}

func (d *mapper) failf(rule, path, format string, args ...any) {
	if d.fail == nil {
		d.fail = docIssue(rule, path, fmt.Sprintf(format, args...))
	}
}

func (d *mapper) expect(n *jnode, kind jkind, path string) bool {
	if d.fail != nil {
		return false
	}
	if n.kind != kind {
		d.failf(RuleInvalidDocument, path, "应为%s，实际为%s", jkindNames[kind], jkindNames[n.kind])
		return false
	}
	return true
}

// object 逐个处理对象成员；fn 返回 false 表示未知键，严格模式下报错。
func (d *mapper) object(n *jnode, path string, fn func(key string, v *jnode, p string) bool) {
	if !d.expect(n, jObject, path) {
		return
	}
	for _, mb := range n.members {
		if !fn(mb.key, mb.val, joinPath(path, mb.key)) && d.strict {
			d.failf(RuleUnknownField, joinPath(path, clip(mb.key)), "未定义的字段 %q", clip(mb.key))
		}
		if d.fail != nil {
			return
		}
	}
}

func (d *mapper) array(n *jnode, path string, fn func(v *jnode, p string)) {
	if !d.expect(n, jArray, path) {
		return
	}
	for i, it := range n.items {
		fn(it, path+"["+strconv.Itoa(i)+"]")
		if d.fail != nil {
			return
		}
	}
}

func (d *mapper) str(n *jnode, path string) string {
	if !d.expect(n, jString, path) {
		return ""
	}
	return n.text
}

// int64Of 解析整数：数值字面量，allowString 时也接受十进制字符串（long 超出 ±(2^53−1) 的写法）。
func (d *mapper) int64Of(n *jnode, path string, allowString bool) int64 {
	if d.fail != nil {
		return 0
	}
	if n.kind != jNumber && (!allowString || n.kind != jString) {
		d.failf(RuleInvalidDocument, path, "应为整数")
		return 0
	}
	v, err := strconv.ParseInt(n.text, 10, 64)
	if err != nil {
		d.failf(RuleInvalidDocument, path, "应为 64 位整数：%q", clip(n.text))
		return 0
	}
	return v
}

func (d *mapper) int32Of(n *jnode, path string) int32 {
	if !d.expect(n, jNumber, path) {
		return 0
	}
	v, err := strconv.ParseInt(n.text, 10, 32)
	if err != nil {
		d.failf(RuleInvalidDocument, path, "应为 32 位整数：%q", clip(n.text))
		return 0
	}
	return int32(v)
}

func (d *mapper) floatOf(n *jnode, path string) float64 {
	if !d.expect(n, jNumber, path) {
		return 0
	}
	v, err := strconv.ParseFloat(n.text, 64)
	if err != nil {
		d.failf(RuleInvalidDocument, path, "应为有限数：%q", clip(n.text))
		return 0
	}
	return v
}

// enumOf 按名称解析枚举取值，未知取值记为 RuleUnsupported。
func enumOf[K comparable](d *mapper, names map[K]string, n *jnode, path, what string) K {
	s := d.str(n, path)
	k, ok := lookupName(names, s)
	if !ok && d.fail == nil {
		d.failf(RuleUnsupported, path, "不支持的%s %q", what, clip(s))
	}
	return k
}

func (d *mapper) model(root *jnode) *Model {
	if !d.expect(root, jObject, "") {
		return nil
	}
	if !d.schema(root) {
		return nil
	}
	m := &Model{}
	d.object(root, "", func(k string, v *jnode, p string) bool {
		switch k {
		case "schema":
		case "properties":
			m.Properties = d.properties(v, p)
		case "events":
			m.Events = d.events(v, p)
		case "services":
			m.Services = d.services(v, p)
		case "modules":
			d.array(v, p, func(n *jnode, ip string) { m.Modules = append(m.Modules, d.module(n, ip)) })
		default:
			return false
		}
		return true
	})
	return m
}

// schema 先于其他字段检查 schema 版本，使新版本文档报告的是 schema 不支持而不是其中的新内容。
func (d *mapper) schema(root *jnode) bool {
	for _, mb := range root.members {
		if mb.key != "schema" {
			continue
		}
		s := d.str(mb.val, "schema")
		if d.fail == nil && s != SchemaV1 {
			d.failf(RuleUnsupported, "schema", "不支持的 schema 版本 %q", clip(s))
		}
		return d.fail == nil
	}
	d.failf(RuleRequired, "schema", "缺少 schema")
	return false
}

func (d *mapper) module(n *jnode, path string) Module {
	var mod Module
	d.object(n, path, func(k string, v *jnode, p string) bool {
		switch k {
		case "identifier":
			mod.Identifier = d.str(v, p)
		case "name":
			mod.Name = d.str(v, p)
		case "description":
			mod.Description = d.str(v, p)
		case "properties":
			mod.Properties = d.properties(v, p)
		case "events":
			mod.Events = d.events(v, p)
		case "services":
			mod.Services = d.services(v, p)
		default:
			return false
		}
		return true
	})
	return mod
}

func (d *mapper) properties(n *jnode, path string) []Property {
	var out []Property
	d.array(n, path, func(it *jnode, ip string) {
		var pr Property
		d.object(it, ip, func(k string, v *jnode, p string) bool {
			switch k {
			case "identifier":
				pr.Identifier = d.str(v, p)
			case "name":
				pr.Name = d.str(v, p)
			case "description":
				pr.Description = d.str(v, p)
			case "accessMode":
				pr.AccessMode = enumOf(d, accessModeNames, v, p, "读写模式")
			case "dataType":
				pr.DataType = d.dataType(v, p)
			default:
				return false
			}
			return true
		})
		out = append(out, pr)
	})
	return out
}

func (d *mapper) events(n *jnode, path string) []Event {
	var out []Event
	d.array(n, path, func(it *jnode, ip string) {
		var ev Event
		d.object(it, ip, func(k string, v *jnode, p string) bool {
			switch k {
			case "identifier":
				ev.Identifier = d.str(v, p)
			case "name":
				ev.Name = d.str(v, p)
			case "description":
				ev.Description = d.str(v, p)
			case "level":
				ev.Level = enumOf(d, levelNames, v, p, "事件级别")
			case "outputs":
				ev.Outputs = d.fields(v, p)
			default:
				return false
			}
			return true
		})
		out = append(out, ev)
	})
	return out
}

func (d *mapper) services(n *jnode, path string) []Service {
	var out []Service
	d.array(n, path, func(it *jnode, ip string) {
		var sv Service
		d.object(it, ip, func(k string, v *jnode, p string) bool {
			switch k {
			case "identifier":
				sv.Identifier = d.str(v, p)
			case "name":
				sv.Name = d.str(v, p)
			case "description":
				sv.Description = d.str(v, p)
			case "callType":
				sv.CallType = enumOf(d, callTypeNames, v, p, "调用方式")
			case "inputs":
				sv.Inputs = d.fields(v, p)
			case "outputs":
				sv.Outputs = d.fields(v, p)
			default:
				return false
			}
			return true
		})
		out = append(out, sv)
	})
	return out
}

func (d *mapper) fields(n *jnode, path string) []Field {
	var out []Field
	d.array(n, path, func(it *jnode, ip string) {
		var f Field
		d.object(it, ip, func(k string, v *jnode, p string) bool {
			switch k {
			case "identifier":
				f.Identifier = d.str(v, p)
			case "name":
				f.Name = d.str(v, p)
			case "dataType":
				f.DataType = d.dataType(v, p)
			default:
				return false
			}
			return true
		})
		out = append(out, f)
	})
	return out
}

func (d *mapper) dataType(n *jnode, path string) DataType {
	var (
		dt        DataType
		specs     *jnode
		specsPath string
	)
	d.object(n, path, func(k string, v *jnode, p string) bool {
		switch k {
		case "type":
			dt.Type = enumOf(d, typeNames, v, p, "数据类型")
		case "specs":
			specs, specsPath = v, p
		default:
			return false
		}
		return true
	})
	// 缺少 type 时由 Validate 报告；specs 只在类型已知时解析。
	if d.fail == nil && specs != nil && dt.Type != 0 {
		d.specs(&dt, specs, specsPath)
	}
	return dt
}

func (d *mapper) specs(dt *DataType, n *jnode, path string) {
	switch dt.Type {
	case TypeInt, TypeLong:
		dt.Int = d.intSpecs(n, path)
	case TypeFloat, TypeDouble:
		dt.Float = d.floatSpecs(n, path)
	case TypeBool:
		dt.Bool = d.boolSpecs(n, path)
	case TypeEnum:
		dt.Enum = d.enumSpecs(n, path)
	case TypeText:
		dt.Text = &TextSpecs{}
		d.object(n, path, func(k string, v *jnode, p string) bool {
			if k != "maxLength" {
				return false
			}
			dt.Text.MaxLength = int(d.int32Of(v, p))
			return true
		})
	case TypeStruct:
		dt.Struct = &StructSpecs{}
		d.object(n, path, func(k string, v *jnode, p string) bool {
			if k != "fields" {
				return false
			}
			dt.Struct.Fields = d.fields(v, p)
			return true
		})
	case TypeArray:
		dt.Array = d.arraySpecs(n, path)
	default: // TypeDate 没有 specs：严格模式下任何键都是未知字段
		d.object(n, path, func(string, *jnode, string) bool { return false })
	}
}

func (d *mapper) intSpecs(n *jnode, path string) *IntSpecs {
	s := &IntSpecs{}
	d.object(n, path, func(k string, v *jnode, p string) bool {
		switch k {
		case "min":
			s.Min = ptr(d.int64Of(v, p, true))
		case "max":
			s.Max = ptr(d.int64Of(v, p, true))
		case "step":
			s.Step = ptr(d.int64Of(v, p, true))
		case "unit":
			s.Unit = d.str(v, p)
		default:
			return false
		}
		return true
	})
	if *s == (IntSpecs{}) {
		return nil
	}
	return s
}

func (d *mapper) floatSpecs(n *jnode, path string) *FloatSpecs {
	s := &FloatSpecs{}
	d.object(n, path, func(k string, v *jnode, p string) bool {
		switch k {
		case "min":
			s.Min = ptr(d.floatOf(v, p))
		case "max":
			s.Max = ptr(d.floatOf(v, p))
		case "step":
			s.Step = ptr(d.floatOf(v, p))
		case "unit":
			s.Unit = d.str(v, p)
		default:
			return false
		}
		return true
	})
	if *s == (FloatSpecs{}) {
		return nil
	}
	return s
}

func (d *mapper) boolSpecs(n *jnode, path string) *BoolSpecs {
	s := &BoolSpecs{}
	d.object(n, path, func(k string, v *jnode, p string) bool {
		switch k {
		case "falseLabel":
			s.FalseLabel = d.str(v, p)
		case "trueLabel":
			s.TrueLabel = d.str(v, p)
		default:
			return false
		}
		return true
	})
	if *s == (BoolSpecs{}) {
		return nil
	}
	return s
}

func (d *mapper) enumSpecs(n *jnode, path string) *EnumSpecs {
	s := &EnumSpecs{}
	d.object(n, path, func(k string, v *jnode, p string) bool {
		if k != "items" {
			return false
		}
		d.array(v, p, func(it *jnode, ip string) {
			var item EnumItem
			d.object(it, ip, func(k string, v *jnode, p string) bool {
				switch k {
				case "value":
					item.Value = d.int32Of(v, p)
				case "label":
					item.Label = d.str(v, p)
				default:
					return false
				}
				return true
			})
			s.Items = append(s.Items, item)
		})
		return true
	})
	return s
}

func (d *mapper) arraySpecs(n *jnode, path string) *ArraySpecs {
	s := &ArraySpecs{}
	d.object(n, path, func(k string, v *jnode, p string) bool {
		switch k {
		case "maxSize":
			s.MaxSize = int(d.int32Of(v, p))
		case "item":
			s.Item = d.dataType(v, p)
		default:
			return false
		}
		return true
	})
	return s
}

func ptr[T any](v T) *T { return &v }
