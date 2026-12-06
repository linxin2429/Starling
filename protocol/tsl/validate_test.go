package tsl

import (
	"math"
	"strings"
	"testing"
)

// baseModel 返回覆盖全部要素与类型的合法模型。
func baseModel() *Model {
	return &Model{
		Properties: []Property{
			prop("temperature", DataType{Type: TypeDouble, Float: &FloatSpecs{Min: ptr(-40.0), Max: ptr(125.0)}}),
			prop("count", intRange(0, 10)),
			prop("label", text(64)),
			prop("location", structOfFields(field("lng", scalar(TypeDouble)), field("lat", scalar(TypeDouble)))),
			prop("samples", arrayOf(8, scalar(TypeInt))),
		},
		Events: []Event{{
			Identifier: "overheat", Name: "过热", Level: LevelAlert,
			Outputs: []Field{field("temp", scalar(TypeDouble))},
		}},
		Services: []Service{{
			Identifier: "reboot", Name: "重启", CallType: CallAsync,
			Inputs:  []Field{field("delay", intRange(0, 60))},
			Outputs: []Field{field("ok", scalar(TypeBool))},
		}},
		Modules: []Module{{
			Identifier: "pump", Name: "水泵",
			Properties: []Property{prop("speed", scalar(TypeInt))},
			Events:     []Event{{Identifier: "dry", Name: "空转", Level: LevelError}},
			Services:   []Service{{Identifier: "start", Name: "启动", CallType: CallSync}},
		}},
	}
}

func TestValidateBaseModel(t *testing.T) {
	t.Parallel()
	if err := baseModel().Validate(); err != nil {
		t.Fatal(err)
	}
	var nilModel *Model
	assertRule(t, nilModel.Validate(), RuleRequired, "")
}

func TestValidateRules(t *testing.T) {
	t.Parallel()
	id64 := "a" + strings.Repeat("b", 63)
	tests := []struct {
		name   string
		mutate func(m *Model)
		rule   string
		path   string
	}{
		// 标识符
		{"标识符为空", func(m *Model) { m.Properties[0].Identifier = "" }, RuleRequired, "properties[0]"},
		// 标识符不合法时路径以下标代替标识符。
		{"下划线开头", func(m *Model) { m.Properties[0].Identifier = "_t" }, RuleInvalidIdentifier, "properties[0]"},
		{"下划线结尾", func(m *Model) { m.Properties[0].Identifier = "t_" }, RuleInvalidIdentifier, "properties[0]"},
		{"连续下划线", func(m *Model) { m.Properties[0].Identifier = "a__b" }, RuleInvalidIdentifier, "properties[0]"},
		{"数字开头", func(m *Model) { m.Properties[0].Identifier = "1a" }, RuleInvalidIdentifier, "properties[0]"},
		{"含连字符", func(m *Model) { m.Properties[0].Identifier = "a-b" }, RuleInvalidIdentifier, "properties[0]"},
		{"超过 64 字节", func(m *Model) { m.Properties[0].Identifier = id64 + "c" }, RuleInvalidIdentifier, "properties[0]"},
		{"模块标识符不合法", func(m *Model) { m.Modules[0].Identifier = "pump_" }, RuleInvalidIdentifier, "modules[0]"},
		{"字段标识符不合法", func(m *Model) {
			m.Properties[3].DataType.Struct.Fields[0].Identifier = "l__ng"
		}, RuleInvalidIdentifier, "properties.location.data_type.fields[0]"},
		{"参数标识符不合法", func(m *Model) { m.Events[0].Outputs[0].Identifier = "_t" }, RuleInvalidIdentifier, "events.overheat.outputs[0]"},
		{"完整标识符超过 64 字节", func(m *Model) {
			m.Modules[0].Properties[0].Identifier = strings.Repeat("s", 60)
		}, RuleIdentifierTooLong, "modules.pump.properties." + strings.Repeat("s", 60)},
		// 作用域
		{"默认模块属性与事件重名", func(m *Model) { m.Events[0].Identifier = "Temperature" }, RuleDuplicateIdentifier, "events.Temperature"},
		{"模块与默认模块属性重名", func(m *Model) { m.Modules[0].Identifier = "Location" }, RuleDuplicateIdentifier, "modules.Location"},
		{"模块内属性与服务重名", func(m *Model) { m.Modules[0].Services[0].Identifier = "SPEED" }, RuleDuplicateIdentifier, "modules.pump.services.SPEED"},
		{"struct 字段重名", func(m *Model) {
			m.Properties[3].DataType.Struct.Fields[1].Identifier = "LNG"
		}, RuleDuplicateIdentifier, "properties.location.data_type.fields.LNG"},
		{"参数重名", func(m *Model) {
			m.Services[0].Inputs = append(m.Services[0].Inputs, field("Delay", scalar(TypeInt)))
		}, RuleDuplicateIdentifier, "services.reboot.inputs.Delay"},
		{"字段保留名 value", func(m *Model) {
			m.Properties[3].DataType.Struct.Fields[0].Identifier = "Value"
		}, RuleReservedFieldName, "properties.location.data_type.fields.Value"},
		{"数组元素 struct 的保留名 time", func(m *Model) {
			m.Properties[4].DataType = arrayOf(2, structOfFields(field("TIME", scalar(TypeInt))))
		}, RuleReservedFieldName, "properties.samples.data_type.item.fields.TIME"},
		{"参数中 struct 的保留名", func(m *Model) {
			m.Events[0].Outputs[0].DataType = structOfFields(field("value", scalar(TypeInt)))
		}, RuleReservedFieldName, "events.overheat.outputs.temp.data_type.fields.value"},
		// 显示信息
		{"显示名为空", func(m *Model) { m.Properties[0].Name = "" }, RuleRequired, "properties.temperature.name"},
		{"显示名 65 字符", func(m *Model) { m.Properties[0].Name = strings.Repeat("名", 65) }, RuleTooLong, "properties.temperature.name"},
		{"描述 257 字符", func(m *Model) { m.Modules[0].Description = strings.Repeat("d", 257) }, RuleTooLong, "modules.pump.description"},
		{"显示名非 UTF-8", func(m *Model) { m.Events[0].Name = "\xff" }, RuleTooLong, "events.overheat.name"},
		{"字段显示名为空", func(m *Model) { m.Services[0].Inputs[0].Name = "" }, RuleRequired, "services.reboot.inputs.delay.name"},
		{"单位 33 字符", func(m *Model) { m.Properties[1].DataType.Int.Unit = strings.Repeat("u", 33) }, RuleTooLong, ""},
		{"布尔标签超长", func(m *Model) {
			m.Properties[0].DataType = DataType{Type: TypeBool, Bool: &BoolSpecs{TrueLabel: strings.Repeat("t", 33)}}
		}, RuleTooLong, "properties.temperature.data_type.true_label"},
		{"枚举显示名为空", func(m *Model) {
			m.Properties[0].DataType = enumOfValues(1)
			m.Properties[0].DataType.Enum.Items[0].Label = ""
		}, RuleRequired, ""},
		{"枚举显示名超长", func(m *Model) {
			m.Properties[0].DataType = enumOfValues(1)
			m.Properties[0].DataType.Enum.Items[0].Label = strings.Repeat("l", 33)
		}, RuleTooLong, ""},
		// 枚举取值
		{"缺少读写模式", func(m *Model) { m.Properties[0].AccessMode = 0 }, RuleRequired, "properties.temperature.access_mode"},
		{"未知读写模式", func(m *Model) { m.Properties[0].AccessMode = 9 }, RuleUnsupported, "properties.temperature.access_mode"},
		{"缺少事件级别", func(m *Model) { m.Events[0].Level = 0 }, RuleRequired, "events.overheat.level"},
		{"缺少调用方式", func(m *Model) { m.Services[0].CallType = 0 }, RuleRequired, "services.reboot.call_type"},
		{"缺少数据类型", func(m *Model) { m.Properties[0].DataType = DataType{} }, RuleRequired, "properties.temperature.data_type.type"},
		{"未知数据类型", func(m *Model) { m.Properties[0].DataType = DataType{Type: 99} }, RuleUnsupported, ""},
		// specs
		{"specs 不匹配", func(m *Model) { m.Properties[0].DataType.Text = &TextSpecs{MaxLength: 1} }, RuleSpecsMismatch, "properties.temperature.data_type"},
		{"date 带 specs", func(m *Model) { m.Properties[0].DataType = DataType{Type: TypeDate, Int: &IntSpecs{}} }, RuleSpecsMismatch, ""},
		{"int 超出 32 位", func(m *Model) { m.Properties[1].DataType.Int.Max = ptr(int64(math.MaxInt32) + 1) }, RuleInvalidSpecs, ""},
		{"int min 大于 max", func(m *Model) { m.Properties[1].DataType = intRange(5, 4) }, RuleInvalidSpecs, ""},
		{"long 步长为 0", func(m *Model) {
			m.Properties[1].DataType = DataType{Type: TypeLong, Int: &IntSpecs{Step: ptr(int64(0))}}
		}, RuleInvalidSpecs, ""},
		{"double 无穷", func(m *Model) { m.Properties[0].DataType.Float.Max = ptr(math.Inf(1)) }, RuleInvalidSpecs, ""},
		{"double NaN", func(m *Model) { m.Properties[0].DataType.Float.Min = ptr(math.NaN()) }, RuleInvalidSpecs, ""},
		{"float 超出单精度", func(m *Model) {
			m.Properties[0].DataType = DataType{Type: TypeFloat, Float: &FloatSpecs{Max: ptr(1e39)}}
		}, RuleInvalidSpecs, ""},
		{"float min 大于 max", func(m *Model) { m.Properties[0].DataType.Float.Min = ptr(200.0) }, RuleInvalidSpecs, ""},
		{"float 步长为负", func(m *Model) { m.Properties[0].DataType.Float.Step = ptr(-1.0) }, RuleInvalidSpecs, ""},
		{"float 单位超长", func(m *Model) { m.Properties[0].DataType.Float.Unit = strings.Repeat("u", 33) }, RuleTooLong, ""},
		{"enum 缺少 specs", func(m *Model) { m.Properties[0].DataType = DataType{Type: TypeEnum} }, RuleRequired, ""},
		{"enum 没有项", func(m *Model) { m.Properties[0].DataType = DataType{Type: TypeEnum, Enum: &EnumSpecs{}} }, RuleInvalidSpecs, ""},
		{"enum 值重复", func(m *Model) { m.Properties[0].DataType = enumOfValues(1, 2, 1) }, RuleInvalidSpecs, "properties.temperature.data_type.items[2]"},
		{"enum 101 项", func(m *Model) {
			vals := make([]int32, MaxEnumItems+1)
			for i := range vals {
				vals[i] = int32(i)
			}
			m.Properties[0].DataType = enumOfValues(vals...)
		}, RuleLimitExceeded, "properties.temperature.data_type"},
		{"text 缺少 specs", func(m *Model) { m.Properties[2].DataType = DataType{Type: TypeText} }, RuleRequired, ""},
		{"text 长度 0", func(m *Model) { m.Properties[2].DataType = text(0) }, RuleInvalidSpecs, "properties.label.data_type.max_length"},
		{"text 长度 10241", func(m *Model) { m.Properties[2].DataType = text(MaxTextLength + 1) }, RuleLimitExceeded, ""},
		{"struct 缺少 specs", func(m *Model) { m.Properties[3].DataType = DataType{Type: TypeStruct} }, RuleRequired, ""},
		{"struct 没有字段", func(m *Model) { m.Properties[3].DataType = structOfFields() }, RuleInvalidSpecs, ""},
		{"struct 51 个字段", func(m *Model) {
			fs := make([]Field, 0, MaxStructFields+1)
			for i := range MaxStructFields + 1 {
				fs = append(fs, field("f"+itoa(i), scalar(TypeInt)))
			}
			m.Properties[3].DataType = structOfFields(fs...)
		}, RuleLimitExceeded, "properties.location.data_type"},
		{"struct 嵌套 struct", func(m *Model) {
			m.Properties[3].DataType = structOfFields(field("inner", structOfFields(field("x", scalar(TypeInt)))))
		}, RuleNestingNotAllowed, "properties.location.data_type.fields.inner.data_type"},
		{"struct 含 array", func(m *Model) {
			m.Properties[3].DataType = structOfFields(field("arr", arrayOf(2, scalar(TypeInt))))
		}, RuleNestingNotAllowed, ""},
		{"array 缺少 specs", func(m *Model) { m.Properties[4].DataType = DataType{Type: TypeArray} }, RuleRequired, ""},
		{"array 元素 0", func(m *Model) { m.Properties[4].DataType = arrayOf(0, scalar(TypeInt)) }, RuleInvalidSpecs, ""},
		{"array 元素 513", func(m *Model) { m.Properties[4].DataType = arrayOf(MaxArraySize+1, scalar(TypeInt)) }, RuleLimitExceeded, ""},
		{"array 嵌套 array", func(m *Model) {
			m.Properties[4].DataType = arrayOf(2, arrayOf(2, scalar(TypeInt)))
		}, RuleNestingNotAllowed, "properties.samples.data_type.item"},
		{"array 元素类型缺失", func(m *Model) { m.Properties[4].DataType = arrayOf(2, DataType{}) }, RuleRequired, ""},
		{"参数 struct 嵌套 struct", func(m *Model) {
			m.Services[0].Outputs[0].DataType = structOfFields(field("a", structOfFields(field("b", scalar(TypeInt)))))
		}, RuleNestingNotAllowed, ""},
		// 数量
		{"属性 1001 个（含模块）", func(m *Model) {
			for i := range MaxProperties - len(m.Properties) {
				m.Modules[0].Properties = append(m.Modules[0].Properties, prop("q"+itoa(i), scalar(TypeBool)))
			}
		}, RuleLimitExceeded, "properties"},
		{"事件 201 个", func(m *Model) {
			for i := range MaxEvents {
				m.Modules[0].Events = append(m.Modules[0].Events, Event{Identifier: "e" + itoa(i), Name: "e", Level: LevelInfo})
			}
		}, RuleLimitExceeded, "events"},
		{"服务 201 个", func(m *Model) {
			for i := range MaxServices {
				m.Services = append(m.Services, Service{Identifier: "s" + itoa(i), Name: "s", CallType: CallSync})
			}
		}, RuleLimitExceeded, "services"},
		{"模块 21 个", func(m *Model) {
			for i := range MaxModules {
				m.Modules = append(m.Modules, Module{Identifier: "m" + itoa(i), Name: "m"})
			}
		}, RuleLimitExceeded, "modules"},
		{"参数 51 个", func(m *Model) {
			for i := range MaxParams {
				m.Events[0].Outputs = append(m.Events[0].Outputs, field("o"+itoa(i), scalar(TypeBool)))
			}
		}, RuleLimitExceeded, "events.overheat.outputs"},
		// 列名
		{"列名超过 64 字节", func(m *Model) {
			m.Modules[0].Identifier = strings.Repeat("m", 30)
			m.Modules[0].Properties[0] = prop(strings.Repeat("p", 30), structOfFields(field("abc", scalar(TypeInt))))
		}, RuleColumnNameTooLong, "modules." + strings.Repeat("m", 30) + ".properties." + strings.Repeat("p", 30) + ".data_type.fields.abc"},
		{"text 属性的列名超过 64 字节", func(m *Model) {
			m.Modules[0].Identifier = strings.Repeat("m", 31)
			m.Modules[0].Properties[0] = prop(strings.Repeat("p", 31), text(2000))
		}, RuleColumnNameTooLong, ""},
		{"大小写不同导致列名冲突", func(m *Model) { m.Properties[1].Identifier = "Temperature" }, RuleColumnNameConflict, "properties.Temperature"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := baseModel()
			tt.mutate(m)
			assertRule(t, m.Validate(), tt.rule, tt.path)
		})
	}
}

// TestValidateLimitsBoundary 验证数量与长度上限本身是允许的。
func TestValidateLimitsBoundary(t *testing.T) {
	t.Parallel()
	m := &Model{}
	for i := range MaxProperties {
		m.Properties = append(m.Properties, prop("p"+itoa(i), scalar(TypeBool)))
	}
	for i := range MaxEvents {
		m.Events = append(m.Events, Event{Identifier: "e" + itoa(i), Name: "e", Level: LevelInfo})
	}
	for i := range MaxServices {
		m.Services = append(m.Services, Service{Identifier: "s" + itoa(i), Name: "s", CallType: CallSync})
	}
	for i := range MaxModules {
		m.Modules = append(m.Modules, Module{Identifier: "m" + itoa(i), Name: "m"})
	}
	fields := make([]Field, 0, MaxStructFields)
	for i := range MaxStructFields {
		fields = append(fields, field("f"+itoa(i), scalar(TypeInt)))
	}
	m.Properties[0].DataType = structOfFields(fields...)
	m.Properties[1].DataType = arrayOf(MaxArraySize, scalar(TypeInt))
	m.Properties[2].DataType = text(MaxTextLength)
	vals := make([]int32, MaxEnumItems)
	for i := range vals {
		vals[i] = int32(i)
	}
	m.Properties[3].DataType = enumOfValues(vals...)
	// 列名 c_ + 30 + __ + 30 = 64 字节；数组属性没有列，完整标识符可以恰为 64 字节。
	m.Modules[0].Identifier = strings.Repeat("m", 30)
	m.Modules[0].Properties = []Property{prop(strings.Repeat("p", 30), scalar(TypeInt))}
	m.Modules[1].Identifier = "x"
	m.Modules[1].Properties = []Property{prop(strings.Repeat("q", 62), arrayOf(1, scalar(TypeBool)))}
	m.Properties = m.Properties[:MaxProperties-2]
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
}

// TestValidateValueSize 覆盖取值最坏编码长度的边界：数组属性 16 KiB、事件参数与服务参数 16000 字节。
func TestValidateValueSize(t *testing.T) {
	t.Parallel()
	// 数组：2 + n × 11 + (n − 1) = 12n + 1；n = 512 时 6145。text 元素：2 + n × (2 + 6L) + (n − 1)。
	// L = 4 时元素 26，n 个元素 27n + 1；n = 512 时 13825 ≤ 16384；L = 5 时 32n + 1 = 16385 > 16384。
	tests := []struct {
		name string
		m    *Model
		ok   bool
	}{
		{"数组恰好不超", &Model{Properties: []Property{prop("a", arrayOf(512, text(4)))}}, true},
		{"数组超 1 字节", &Model{Properties: []Property{prop("a", arrayOf(512, text(5)))}}, false},
		// 事件参数：2 + (len("t")+3+2+6L) = 8 + 6L；L = 2665 → 15998；L = 2666 → 16004。
		{"事件参数不超", &Model{Events: []Event{{
			Identifier: "e", Name: "e", Level: LevelInfo, Outputs: []Field{field("t", text(2665))},
		}}}, true},
		{"事件参数超", &Model{Events: []Event{{
			Identifier: "e", Name: "e", Level: LevelInfo, Outputs: []Field{field("t", text(2666))},
		}}}, false},
		{"服务输出参数超", &Model{Services: []Service{{
			Identifier: "s", Name: "s", CallType: CallSync, Outputs: []Field{field("t", text(2666))},
		}}}, false},
		{"服务输入与输出分别计", &Model{Services: []Service{{
			Identifier: "s", Name: "s", CallType: CallSync,
			Inputs: []Field{field("t", text(2665))}, Outputs: []Field{field("t", text(2665))},
		}}}, true},
		{"按列存储的 struct 不检查", &Model{Properties: []Property{prop("s", structOfFields(
			field("a", text(1024)), field("b", text(1024)), field("c", text(1024)),
		))}}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.m.Validate()
			if tt.ok {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			assertRule(t, err, RuleValueSizeExceeded, "")
		})
	}
}

func TestWorstValueBytes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		dt   DataType
		want int64
	}{
		{"int", scalar(TypeInt), 11},
		{"enum", enumOfValues(1), 11},
		{"long", scalar(TypeLong), 22},
		{"date", scalar(TypeDate), 22},
		{"float", scalar(TypeFloat), 24},
		{"double", scalar(TypeDouble), 24},
		{"bool", scalar(TypeBool), 5},
		{"text", text(10), 62},
		{"struct", structOfFields(field("ab", scalar(TypeBool)), field("c", scalar(TypeInt))), 2 + (2 + 3 + 5) + (1 + 3 + 11) + 1},
		{"array", arrayOf(3, scalar(TypeBool)), 2 + 15 + 2},
		{"text_without_specs", DataType{Type: TypeText}, 2},
		{"struct_without_specs", DataType{Type: TypeStruct}, 2},
		{"array_without_specs", DataType{Type: TypeArray}, 2},
		{"unknown_type", DataType{}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := worstValueBytes(&tt.dt); got != tt.want {
				t.Fatalf("%v：%d，期望 %d", tt.dt.Type, got, tt.want)
			}
		})
	}
	if worstObjectBytes(nil) != 2 {
		t.Fatal("空参数对象为 {}")
	}
}
