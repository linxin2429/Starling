package tsl

import "strings"

// elementKind 是台账要素的种类。
type elementKind int

const (
	kindModule elementKind = iota + 1
	kindProperty
	kindEvent
	kindService
	kindParam
	kindField
)

var kindNames = map[elementKind]string{
	kindModule: "module", kindProperty: "property", kindEvent: "event",
	kindService: "service", kindParam: "param", kindField: "field",
}

// String 返回台账 JSON 中的种类名。
func (k elementKind) String() string { return kindNames[k] }

// collection 返回问题路径中该种类的集合名。
func (k elementKind) collection() string {
	switch k {
	case kindModule:
		return "modules"
	case kindProperty:
		return "properties"
	case kindEvent:
		return "events"
	default:
		return "services"
	}
}

// storageKind 是属性的存储位置。
type storageKind string

const (
	storageColumn storageKind = "column"
	storageExt    storageKind = "ext"
)

// melem 是模型中的一个要素。
//
// 标识路径（path）在作用域内唯一标识要素，键（key）是它的小写形式：
// 顶层作用域为 identifier（模块与默认模块的属性、事件、服务）；模块内为 module:identifier；
// struct 字段（含数组元素 struct 的字段）为「所属属性或参数的标识路径.字段」；
// 参数为「事件或服务的标识路径.inputs|outputs.参数」。标识符不含 . 与 :，因此路径无歧义。
type melem struct {
	key     string
	path    string
	ident   string
	display string // 问题路径，如 modules.pump.properties.speed
	kind    elementKind
	sig     string    // 类型签名：标量类型名、struct、array<元素类型>；模块、事件、服务为空
	parent  string    // 父要素的键，顶层为空
	dt      *DataType // 属性、参数、字段
	access  AccessMode
	level   Level
	call    CallType
}

// typeSignature 返回类型签名：只含类型与数组元素的类型，不含取值约束与 struct 字段（字段是独立的要素）。
func typeSignature(dt *DataType) string {
	if dt.Type == TypeArray && dt.Array != nil {
		return "array<" + dt.Array.Item.Type.String() + ">"
	}
	return dt.Type.String()
}

// walkModel 按定义顺序列出模型的全部要素（父要素在子要素之前）。
func walkModel(m *Model) []*melem {
	w := &walker{}
	w.members("", "", m.Properties, m.Events, m.Services)
	for i := range m.Modules {
		mod := &m.Modules[i]
		me := w.add(&melem{
			path: mod.Identifier, ident: mod.Identifier, display: "modules." + mod.Identifier, kind: kindModule,
		})
		w.members(me.key, mod.Identifier+":", mod.Properties, mod.Events, mod.Services)
	}
	return w.out
}

type walker struct {
	out []*melem
}

func (w *walker) add(e *melem) *melem {
	e.key = strings.ToLower(e.path)
	w.out = append(w.out, e)
	return e
}

func (w *walker) members(parent, prefix string, props []Property, events []Event, services []Service) {
	display := func(k elementKind, id string) string {
		if prefix == "" {
			return k.collection() + "." + id
		}
		return "modules." + strings.TrimSuffix(prefix, ":") + "." + k.collection() + "." + id
	}
	for i := range props {
		p := &props[i]
		e := w.add(&melem{
			path: prefix + p.Identifier, ident: p.Identifier, display: display(kindProperty, p.Identifier),
			kind: kindProperty, sig: typeSignature(&p.DataType), parent: parent, dt: &p.DataType, access: p.AccessMode,
		})
		w.fieldsOf(e)
	}
	for i := range events {
		ev := &events[i]
		e := w.add(&melem{
			path: prefix + ev.Identifier, ident: ev.Identifier, display: display(kindEvent, ev.Identifier),
			kind: kindEvent, parent: parent, level: ev.Level,
		})
		w.params(e, "outputs", ev.Outputs)
	}
	for i := range services {
		sv := &services[i]
		e := w.add(&melem{
			path: prefix + sv.Identifier, ident: sv.Identifier, display: display(kindService, sv.Identifier),
			kind: kindService, parent: parent, call: sv.CallType,
		})
		w.params(e, "inputs", sv.Inputs)
		w.params(e, "outputs", sv.Outputs)
	}
}

func (w *walker) params(owner *melem, dir string, fields []Field) {
	for i := range fields {
		f := &fields[i]
		e := w.add(&melem{
			path: owner.path + "." + dir + "." + f.Identifier, ident: f.Identifier,
			display: owner.display + "." + dir + "." + f.Identifier,
			kind:    kindParam, sig: typeSignature(&f.DataType), parent: owner.key, dt: &f.DataType,
		})
		w.fieldsOf(e)
	}
}

// fieldsOf 列出 struct（或数组元素 struct）的字段。
func (w *walker) fieldsOf(owner *melem) {
	st, mid := structOf(owner.dt)
	if st == nil {
		return
	}
	for i := range st.Fields {
		f := &st.Fields[i]
		w.add(&melem{
			path: owner.path + "." + f.Identifier, ident: f.Identifier,
			display: owner.display + mid + f.Identifier,
			kind:    kindField, sig: typeSignature(&f.DataType), parent: owner.key, dt: &f.DataType,
		})
	}
}

// structOf 返回数据类型直接包含的 struct（struct 本身或数组元素）及字段在问题路径中的中缀。
func structOf(dt *DataType) (*StructSpecs, string) {
	switch {
	case dt.Type == TypeStruct:
		return dt.Struct, ".data_type.fields."
	case dt.Type == TypeArray && dt.Array != nil && dt.Array.Item.Type == TypeStruct:
		return dt.Array.Item.Struct, ".data_type.item.fields."
	default:
		return nil, ""
	}
}

// lastSegment 返回标识路径的最后一段（要素自身的标识符）。
func lastSegment(path string) string {
	if i := strings.LastIndexAny(path, ".:"); i >= 0 {
		return path[i+1:]
	}
	return path
}
