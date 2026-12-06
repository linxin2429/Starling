package tsl

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Validate 按结构规则（product 设计第 5.3 节、D7）校验模型，失败返回 *ValidationError（包含全部问题）。
//
// 列名的长度与查重针对「按列存储时会展开的列名」（标量与 text 属性、struct 属性的各字段）检查，与扩展阈值无关；
// 写入 prop_ext 的 struct 属性的取值大小取决于存储位置，由 Ledger.Plan 检查。
func (m *Model) Validate() error {
	return errorOf(m.validate())
}

// dtContext 是数据类型出现的位置，决定允许的类型。
type dtContext int

const (
	ctxAny   dtContext = iota // 属性、参数：任意类型
	ctxField                  // struct 字段：只能是标量
	ctxItem                   // 数组元素：不得为数组
)

// validator 收集结构问题，最多 MaxIssues 项（见 result）。
type validator struct {
	issues
	truncated bool
}

// add 记录问题；已满 MaxIssues 项时只标记截断，使问题列表的大小与输入的规模无关。
func (v *validator) add(rule, path, msg string) {
	if len(v.issues) >= MaxIssues {
		v.truncated = true
		return
	}
	v.issues.add(rule, path, msg)
}

// result 返回问题列表；截断时把最后一项换为说明截断的 limit_exceeded。
func (v *validator) result() []Issue {
	if v.truncated {
		v.issues = v.issues[:MaxIssues-1]
		v.issues.add(RuleLimitExceeded, "", fmt.Sprintf("问题过多，只列出前 %d 个", MaxIssues-1))
	}
	return v.issues
}

func (m *Model) validate() []Issue {
	v := &validator{}
	if m == nil {
		v.add(RuleRequired, "", "物模型为空")
		return v.result()
	}
	v.limits(m)
	top := scope{}
	v.members("", "", m.Properties, m.Events, m.Services, top)
	for i := range m.Modules {
		mod := &m.Modules[i]
		p := elemPath("", "modules", mod.Identifier, i)
		v.identifier(mod.Identifier, p)
		top.claim(v, mod.Identifier, p)
		v.display(mod.Name, mod.Description, p)
		v.members(mod.Identifier, p+".", mod.Properties, mod.Events, mod.Services, scope{})
	}
	v.columns(m)
	return v.result()
}

// limits 检查全产品合计的数量上限。
func (v *validator) limits(m *Model) {
	props, events, services := len(m.Properties), len(m.Events), len(m.Services)
	for i := range m.Modules {
		props += len(m.Modules[i].Properties)
		events += len(m.Modules[i].Events)
		services += len(m.Modules[i].Services)
	}
	v.limit("properties", "属性", props, MaxProperties)
	v.limit("events", "事件", events, MaxEvents)
	v.limit("services", "服务", services, MaxServices)
	v.limit("modules", "自定义模块", len(m.Modules), MaxModules)
}

func (v *validator) limit(path, what string, n, maxN int) {
	if n > maxN {
		v.add(RuleLimitExceeded, path, fmt.Sprintf("%s共 %d 个，超过上限 %d", what, n, maxN))
	}
}

// members 校验一个模块（mod 为空表示默认模块）的属性、事件与服务，sc 是它们所在的作用域。
func (v *validator) members(mod, prefix string, props []Property, events []Event, services []Service, sc scope) {
	for i := range props {
		pr := &props[i]
		p := elemPath(prefix, "properties", pr.Identifier, i)
		v.member(mod, pr.Identifier, pr.Name, pr.Description, p, sc)
		if _, ok := accessModeNames[pr.AccessMode]; !ok {
			v.enumValue(pr.AccessMode == 0, p+".access_mode", "读写模式")
		}
		dp := p + ".data_type"
		v.dataType(&pr.DataType, dp, ctxAny)
		if pr.DataType.Type == TypeArray {
			v.valueSize(worstValueBytes(&pr.DataType), MaxExtValueBytes, dp, "数组取值")
		}
	}
	for i := range events {
		ev := &events[i]
		p := elemPath(prefix, "events", ev.Identifier, i)
		v.member(mod, ev.Identifier, ev.Name, ev.Description, p, sc)
		if _, ok := levelNames[ev.Level]; !ok {
			v.enumValue(ev.Level == 0, p+".level", "事件级别")
		}
		v.params(ev.Outputs, p+".outputs", MaxEventParamsBytes, "事件输出参数对象")
	}
	for i := range services {
		sv := &services[i]
		p := elemPath(prefix, "services", sv.Identifier, i)
		v.member(mod, sv.Identifier, sv.Name, sv.Description, p, sc)
		if _, ok := callTypeNames[sv.CallType]; !ok {
			v.enumValue(sv.CallType == 0, p+".call_type", "调用方式")
		}
		v.params(sv.Inputs, p+".inputs", MaxServiceParamsBytes, "服务输入参数对象")
		v.params(sv.Outputs, p+".outputs", MaxServiceParamsBytes, "服务输出参数对象")
	}
}

// member 校验属性、事件、服务共有的标识符、完整标识符长度、作用域与显示信息。
func (v *validator) member(mod, id, name, desc, path string, sc scope) {
	v.identifier(id, path)
	// 模块或要素的标识符本身不合法时已另行报告，不再检查完整标识符。
	if mod != "" && isIdentifier(mod) && isIdentifier(id) && len(mod)+1+len(id) > MaxIdentifierLen {
		v.add(RuleIdentifierTooLong, path,
			fmt.Sprintf("完整标识符 %s:%s 超过 %d 字节", mod, id, MaxIdentifierLen))
	}
	sc.claim(v, id, path)
	v.display(name, desc, path)
}

func (v *validator) enumValue(missing bool, path, what string) {
	if missing {
		v.add(RuleRequired, path, what+"必填")
		return
	}
	v.add(RuleUnsupported, path, "不支持的"+what)
}

func (v *validator) identifier(id, path string) {
	switch {
	case id == "":
		v.add(RuleRequired, path, "标识符必填")
	case !isIdentifier(id):
		v.add(RuleInvalidIdentifier, path,
			"标识符须以字母开头，只含字母、数字与单个下划线，不以下划线结尾，且不超过 64 字节")
	}
}

func (v *validator) display(name, desc, path string) {
	v.name(name, path)
	v.text(desc, maxDescriptionRunes, path+".description", "描述")
}

func (v *validator) name(name, path string) {
	if name == "" {
		v.add(RuleRequired, path+".name", "显示名必填")
		return
	}
	v.text(name, maxNameRunes, path+".name", "显示名")
}

func (v *validator) text(s string, maxRunes int, path, what string) {
	if !utf8.ValidString(s) {
		v.add(RuleTooLong, path, what+"不是合法的 UTF-8")
		return
	}
	if n := utf8.RuneCountInString(s); n > maxRunes {
		v.add(RuleTooLong, path, fmt.Sprintf("%s共 %d 个字符，超过上限 %d", what, n, maxRunes))
	}
}

func (v *validator) valueSize(worst, maxBytes int64, path, what string) {
	if worst > maxBytes {
		v.add(RuleValueSizeExceeded, path,
			fmt.Sprintf("%s的最坏编码长度为 %d 字节，超过上限 %d", what, worst, maxBytes))
	}
}

// params 校验事件或服务的参数列表与参数对象的最坏编码长度。
func (v *validator) params(fields []Field, path string, maxBytes int64, what string) {
	v.limit(path, "参数", len(fields), MaxParams)
	sc := scope{}
	for i := range fields {
		f := &fields[i]
		p := elemPath(path+".", "", f.Identifier, i)
		v.identifier(f.Identifier, p)
		sc.claim(v, f.Identifier, p)
		v.name(f.Name, p)
		v.dataType(&f.DataType, p+".data_type", ctxAny)
	}
	v.valueSize(worstObjectBytes(fields), maxBytes, path, what)
}

// dataType 校验数据类型、specs 与嵌套规则；path 指向 data_type。
func (v *validator) dataType(dt *DataType, path string, ctx dtContext) {
	if _, ok := typeNames[dt.Type]; !ok {
		v.enumValue(dt.Type == 0, path+".type", "数据类型")
		return
	}
	if msg := nestingViolation(dt.Type, ctx); msg != "" {
		v.add(RuleNestingNotAllowed, path, msg)
		return
	}
	if specsMismatch(dt) {
		v.add(RuleSpecsMismatch, path, "specs 与数据类型 "+dt.Type.String()+" 不匹配")
		return
	}
	switch dt.Type {
	case TypeInt, TypeLong:
		v.intSpecs(dt.Int, path, dt.Type == TypeInt)
	case TypeFloat, TypeDouble:
		v.floatSpecs(dt.Float, path, dt.Type == TypeFloat)
	case TypeBool:
		if dt.Bool != nil {
			v.text(dt.Bool.FalseLabel, maxLabelRunes, path+".false_label", "标签")
			v.text(dt.Bool.TrueLabel, maxLabelRunes, path+".true_label", "标签")
		}
	case TypeEnum:
		v.enumSpecs(dt.Enum, path)
	case TypeText:
		v.textSpecs(dt.Text, path)
	case TypeStruct:
		v.structSpecs(dt.Struct, path)
	case TypeArray:
		v.arraySpecs(dt.Array, path)
	default: // TypeDate 没有 specs
	}
}

// nestingViolation 返回类型在该位置不允许时的说明，允许时为空。
func nestingViolation(t Type, ctx dtContext) string {
	switch {
	case ctx == ctxField && !t.scalar():
		return "struct 的字段只能是标量类型"
	case ctx == ctxItem && t == TypeArray:
		return "数组元素不得为数组"
	default:
		return ""
	}
}

// specsMismatch 判断是否设置了与类型不对应的 specs。
func specsMismatch(dt *DataType) bool {
	t := dt.Type
	checks := [...]struct{ set, ok bool }{
		{dt.Int != nil, t == TypeInt || t == TypeLong},
		{dt.Float != nil, t == TypeFloat || t == TypeDouble},
		{dt.Bool != nil, t == TypeBool},
		{dt.Enum != nil, t == TypeEnum},
		{dt.Text != nil, t == TypeText},
		{dt.Struct != nil, t == TypeStruct},
		{dt.Array != nil, t == TypeArray},
	}
	for _, c := range checks {
		if c.set && !c.ok {
			return true
		}
	}
	return false
}

func (v *validator) intSpecs(s *IntSpecs, path string, is32 bool) {
	if s == nil {
		return
	}
	if is32 {
		for _, x := range []*int64{s.Min, s.Max, s.Step} {
			if x != nil && (*x < math.MinInt32 || *x > math.MaxInt32) {
				v.add(RuleInvalidSpecs, path, "int 的约束超出 32 位整数范围")
				break
			}
		}
	}
	if s.Min != nil && s.Max != nil && *s.Min > *s.Max {
		v.add(RuleInvalidSpecs, path, "min 大于 max")
	}
	if s.Step != nil && *s.Step <= 0 {
		v.add(RuleInvalidSpecs, path, "step 必须为正数")
	}
	v.text(s.Unit, maxLabelRunes, path+".unit", "单位")
}

func (v *validator) floatSpecs(s *FloatSpecs, path string, single bool) {
	if s == nil {
		return
	}
	for _, x := range []*float64{s.Min, s.Max, s.Step} {
		if x == nil {
			continue
		}
		if math.IsNaN(*x) || math.IsInf(*x, 0) || (single && math.Abs(*x) > math.MaxFloat32) {
			v.add(RuleInvalidSpecs, path, "约束必须是有限数（float 不超出单精度范围）")
			return
		}
	}
	if s.Min != nil && s.Max != nil && *s.Min > *s.Max {
		v.add(RuleInvalidSpecs, path, "min 大于 max")
	}
	if s.Step != nil && *s.Step <= 0 {
		v.add(RuleInvalidSpecs, path, "step 必须为正数")
	}
	v.text(s.Unit, maxLabelRunes, path+".unit", "单位")
}

func (v *validator) enumSpecs(s *EnumSpecs, path string) {
	switch {
	case s == nil:
		v.add(RuleRequired, path, "enum 的 specs 必填")
		return
	case len(s.Items) == 0:
		v.add(RuleInvalidSpecs, path, "enum 至少需要 1 个枚举项")
	case len(s.Items) > MaxEnumItems:
		v.add(RuleLimitExceeded, path, fmt.Sprintf("枚举项共 %d 个，超过上限 %d", len(s.Items), MaxEnumItems))
	}
	seen := make(map[int32]bool, len(s.Items))
	for i, it := range s.Items {
		p := path + ".items[" + strconv.Itoa(i) + "]"
		if seen[it.Value] {
			v.add(RuleInvalidSpecs, p, fmt.Sprintf("枚举值 %d 重复", it.Value))
		}
		seen[it.Value] = true
		if it.Label == "" {
			v.add(RuleRequired, p+".label", "枚举项的显示名必填")
		} else {
			v.text(it.Label, maxLabelRunes, p+".label", "枚举项的显示名")
		}
	}
}

func (v *validator) textSpecs(s *TextSpecs, path string) {
	switch {
	case s == nil:
		v.add(RuleRequired, path, "text 的 specs 必填")
	case s.MaxLength < 1:
		v.add(RuleInvalidSpecs, path+".max_length", "text 的最大长度至少为 1 字节")
	case s.MaxLength > MaxTextLength:
		v.add(RuleLimitExceeded, path+".max_length",
			fmt.Sprintf("text 的最大长度 %d 超过上限 %d 字节", s.MaxLength, MaxTextLength))
	}
}

func (v *validator) structSpecs(s *StructSpecs, path string) {
	switch {
	case s == nil:
		v.add(RuleRequired, path, "struct 的 specs 必填")
		return
	case len(s.Fields) == 0:
		v.add(RuleInvalidSpecs, path, "struct 至少需要 1 个字段")
	case len(s.Fields) > MaxStructFields:
		v.add(RuleLimitExceeded, path, fmt.Sprintf("struct 字段共 %d 个，超过上限 %d", len(s.Fields), MaxStructFields))
	}
	sc := scope{}
	for i := range s.Fields {
		f := &s.Fields[i]
		p := elemPath(path+".", "fields", f.Identifier, i)
		v.identifier(f.Identifier, p)
		if isReservedField(f.Identifier) {
			v.add(RuleReservedFieldName, p, "struct 的字段不得命名为 value 或 time（不区分大小写）")
		}
		sc.claim(v, f.Identifier, p)
		v.name(f.Name, p)
		v.dataType(&f.DataType, p+".data_type", ctxField)
	}
}

func (v *validator) arraySpecs(s *ArraySpecs, path string) {
	switch {
	case s == nil:
		v.add(RuleRequired, path, "array 的 specs 必填")
		return
	case s.MaxSize < 1:
		v.add(RuleInvalidSpecs, path+".max_size", "数组的最大元素数至少为 1")
	case s.MaxSize > MaxArraySize:
		v.add(RuleLimitExceeded, path+".max_size",
			fmt.Sprintf("数组的最大元素数 %d 超过上限 %d", s.MaxSize, MaxArraySize))
	}
	v.dataType(&s.Item, path+".item", ctxItem)
}

func isReservedField(id string) bool {
	return strings.EqualFold(id, "value") || strings.EqualFold(id, "time")
}

// columns 检查按列存储时展开的列名不超过 64 字节且互不相同（不同路径不应重名，作为防御检查）。
func (v *validator) columns(m *Model) {
	seen := map[string]string{}
	check := func(segs []string, path string) {
		name := columnName(segs...)
		if len(name) > MaxColumnNameLen {
			v.add(RuleColumnNameTooLong, path, fmt.Sprintf("展开后的列名 %s 超过 %d 字节", name, MaxColumnNameLen))
			return
		}
		if other, ok := seen[name]; ok {
			v.add(RuleColumnNameConflict, path, fmt.Sprintf("展开后的列名 %s 与 %s 相同", name, other))
			return
		}
		seen[name] = path
	}
	visit := func(mod, prefix string, props []Property) {
		for i := range props {
			pr := &props[i]
			if !isIdentifier(pr.Identifier) {
				continue
			}
			segs := []string{pr.Identifier}
			if mod != "" {
				segs = []string{mod, pr.Identifier}
			}
			p := elemPath(prefix, "properties", pr.Identifier, i)
			propertyColumns(pr, segs, p, check)
		}
	}
	visit("", "", m.Properties)
	for i := range m.Modules {
		mod := &m.Modules[i]
		if isIdentifier(mod.Identifier) {
			visit(mod.Identifier, elemPath("", "modules", mod.Identifier, i)+".", mod.Properties)
		}
	}
}

// propertyColumns 对属性按列存储时的每一列调用 fn（数组没有列）。
func propertyColumns(pr *Property, segs []string, path string, fn func(segs []string, path string)) {
	switch pr.DataType.Type {
	case TypeArray:
	case TypeStruct:
		if pr.DataType.Struct == nil {
			return
		}
		for j := range pr.DataType.Struct.Fields {
			f := &pr.DataType.Struct.Fields[j]
			if isIdentifier(f.Identifier) {
				fs := append(append([]string(nil), segs...), f.Identifier)
				fn(fs, elemPath(path+".data_type.", "fields", f.Identifier, j))
			}
		}
	default:
		fn(segs, path)
	}
}

// scope 是不区分大小写的标识符作用域：小写标识符 → 首次出现的路径。
type scope map[string]string

func (s scope) claim(v *validator, id, path string) {
	if id == "" {
		return
	}
	key := strings.ToLower(id)
	if other, ok := s[key]; ok {
		v.add(RuleDuplicateIdentifier, path,
			fmt.Sprintf("标识符 %s 与 %s 在同一作用域内不区分大小写重复", clip(id), other))
		return
	}
	s[key] = path
}

// elemPath 返回要素路径：prefix + collection + "." + identifier；标识符为空或不合法时用下标，
// 使路径的每一段不超过 64 字节。collection 为空时（参数列表）直接以标识符或下标接在 prefix 之后。
func elemPath(prefix, collection, id string, i int) string {
	valid := isIdentifier(id)
	if collection != "" {
		prefix += collection
		if valid {
			return prefix + "." + id
		}
		return prefix + "[" + strconv.Itoa(i) + "]"
	}
	if valid {
		return prefix + id
	}
	return strings.TrimSuffix(prefix, ".") + "[" + strconv.Itoa(i) + "]"
}
