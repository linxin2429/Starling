package tsl

import (
	"bytes"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// publish 以 m 规划下一版本并要求没有错误，返回下一份台账。
func publish(t *testing.T, l *Ledger, m, prev *Model, thr int) (*Ledger, *Plan) {
	t.Helper()
	p, err := l.Plan(m, PlanOptions{TextExtThreshold: thr, Previous: prev})
	if err != nil {
		t.Fatal(err)
	}
	if errs := p.Errors(); len(errs) > 0 {
		t.Fatalf("规划出现错误：%v", errs)
	}
	return p.Next, p
}

func columnNames(cols []Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}

func TestPlanFirstPublish(t *testing.T) {
	t.Parallel()
	m := baseModel()
	next, p := publish(t, nil, m, nil, 0)
	if next.Version() != 1 || len(p.Warnings()) != 0 {
		t.Fatalf("版本 %d，收紧项 %v", next.Version(), p.Warnings())
	}
	want := []Column{
		{Name: "c_count", Type: ColumnInt, FirstVersion: 1},
		{Name: "c_label", Type: ColumnVarchar, Length: 64, FirstVersion: 1},
		{Name: "c_location__lat", Type: ColumnDouble, FirstVersion: 1},
		{Name: "c_location__lng", Type: ColumnDouble, FirstVersion: 1},
		{Name: "c_pump__speed", Type: ColumnInt, FirstVersion: 1},
		{Name: "c_temperature", Type: ColumnDouble, FirstVersion: 1},
	}
	if !reflect.DeepEqual(next.Columns(), want) || !reflect.DeepEqual(p.Added, want) || len(p.Widened) != 0 {
		t.Fatalf("列 %+v，新增 %+v", next.Columns(), p.Added)
	}
	if got := next.ExtProperties(); !reflect.DeepEqual(got, []ExtProperty{{Identifier: "samples", Encoding: ExtJSON}}) {
		t.Fatalf("prop_ext %+v", got)
	}
	if p.RowBytes != 8+4+66+8+8+4+8 || p.ColumnCount != 1+6+3 || next.RowBytes() != p.RowBytes {
		t.Fatalf("行长 %d，列数 %d", p.RowBytes, p.ColumnCount)
	}
}

// TestPlanEmptyColumns 覆盖累积列为空（空模型、只有事件与服务、属性全部写入 prop_ext）与「0 列 → 首次出现列」。
func TestPlanEmptyColumns(t *testing.T) {
	t.Parallel()
	empty := &Model{}
	l1, p1 := publish(t, &Ledger{}, empty, nil, 0)
	if len(l1.Columns()) != 0 || p1.ColumnCount != 4 || p1.RowBytes != 8 || l1.Version() != 1 {
		t.Fatalf("空模型：%+v", p1)
	}
	m2 := &Model{
		Properties: []Property{prop("arr", arrayOf(2, scalar(TypeInt))), prop("doc", text(5000))},
		Events:     []Event{{Identifier: "e", Name: "e", Level: LevelInfo}},
	}
	l2, p2 := publish(t, l1, m2, empty, 0)
	if len(l2.Columns()) != 0 || len(p2.Added) != 0 {
		t.Fatalf("属性全部写入 prop_ext 时不应有列：%+v", l2.Columns())
	}
	wantExt := []ExtProperty{{Identifier: "arr", Encoding: ExtJSON}, {Identifier: "doc", Encoding: ExtText}}
	if !reflect.DeepEqual(l2.ExtProperties(), wantExt) {
		t.Fatalf("prop_ext %+v", l2.ExtProperties())
	}
	m3 := &Model{Properties: append(slices.Clone(m2.Properties), prop("on", scalar(TypeBool)))}
	l3, p3 := publish(t, l2, m3, m2, 0)
	if names := columnNames(p3.Added); !reflect.DeepEqual(names, []string{"c_on"}) || l3.Version() != 3 {
		t.Fatalf("首次出现列：%v", names)
	}
	if !hasIssue(p3.Issues, SeverityWarning, RuleElementRemoved, "events.e") {
		t.Fatalf("删除事件应为收紧项：%v", p3.Issues)
	}
}

func compatibilityModel() *Model {
	return &Model{
		Properties: []Property{
			prop("num", scalar(TypeInt)),
			prop("label", text(64)),
			prop("pos", structOfFields(field("x", scalar(TypeInt)))),
			prop("arr", arrayOf(2, scalar(TypeInt))),
			prop("doc", text(2000)),
		},
		Events:   []Event{{Identifier: "alarm", Name: "a", Level: LevelInfo, Outputs: []Field{field("code", scalar(TypeInt))}}},
		Services: []Service{{Identifier: "op", Name: "o", CallType: CallSync}},
		Modules:  []Module{{Identifier: "pump", Name: "p", Properties: []Property{prop("speed", scalar(TypeInt))}}},
	}
}

func TestPlanCompatibilityErrors(t *testing.T) {
	t.Parallel()
	v1 := compatibilityModel()
	if !reflect.DeepEqual(v1, cloneModel(t, v1)) {
		t.Fatal("兼容性测试模型与规范 JSON 回读结果不一致")
	}
	l1, _ := publish(t, nil, v1, nil, 0)
	tests := []struct {
		name   string
		mutate func(m *Model)
		rule   string
		path   string
	}{
		{"int 改 long", func(m *Model) { m.Properties[0].DataType = scalar(TypeLong) }, RuleTypeChanged, "properties.num.data_type"},
		{"text 改 struct", func(m *Model) {
			m.Properties[1].DataType = structOfFields(field("a", scalar(TypeInt)))
		}, RuleTypeChanged, "properties.label.data_type"},
		{"struct 字段改类型", func(m *Model) {
			m.Properties[2].DataType.Struct.Fields[0].DataType = scalar(TypeDouble)
		}, RuleTypeChanged, "properties.pos.data_type.fields.x.data_type"},
		{"数组元素改类型", func(m *Model) { m.Properties[3].DataType = arrayOf(2, scalar(TypeBool)) }, RuleTypeChanged, ""},
		{"参数改类型", func(m *Model) { m.Events[0].Outputs[0].DataType = text(5) }, RuleTypeChanged, ""},
		{"模块属性改类型", func(m *Model) { m.Modules[0].Properties[0].DataType = scalar(TypeFloat) }, RuleTypeChanged, "modules.pump.properties.speed.data_type"},
		{"属性改作模块", func(m *Model) {
			m.Properties = m.Properties[1:]
			m.Modules = append(m.Modules, Module{Identifier: "num", Name: "n"})
		}, RuleKindChanged, "modules.num"},
		{"事件改作服务", func(m *Model) {
			m.Events = nil
			m.Services = append(m.Services, Service{Identifier: "alarm", Name: "a", CallType: CallSync})
		}, RuleKindChanged, "services.alarm"},
		{"模块改作 struct 属性", func(m *Model) {
			m.Modules = nil
			m.Properties = append(m.Properties, prop("pump", structOfFields(field("speed", scalar(TypeInt)))))
		}, RuleKindChanged, "properties.pump"},
		{"标识符大小写改变", func(m *Model) { m.Properties[0].Identifier = "Num" }, RuleIdentifierCaseChanged, "properties.Num"},
		{"字段大小写改变", func(m *Model) {
			m.Properties[2].DataType.Struct.Fields[0].Identifier = "X"
		}, RuleIdentifierCaseChanged, "properties.pos.data_type.fields.X"},
		{"按列存储的 text 超过列宽上限", func(m *Model) { m.Properties[1].DataType = text(1025) }, RuleStorageRelocated, "properties.label.data_type"},
		{"struct 新增超阈值 text 字段", func(m *Model) {
			m.Properties[2].DataType.Struct.Fields = append(m.Properties[2].DataType.Struct.Fields, field("memo", text(2000)))
		}, RuleStorageRelocated, "properties.pos.data_type.fields.memo.data_type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := compatibilityModel()
			tt.mutate(m)
			p, err := l1.Plan(m, PlanOptions{Previous: v1})
			if err != nil {
				t.Fatal(err)
			}
			if !hasIssue(p.Errors(), SeverityError, tt.rule, tt.path) {
				t.Fatalf("没有 %s %s：%v", tt.rule, tt.path, p.Issues)
			}
			if p.Next == nil {
				t.Fatal("兼容性错误时仍应返回试算台账")
			}
		})
	}
}

// cloneModel 经规范 JSON 深拷贝模型。
func cloneModel(t *testing.T, m *Model) *Model {
	t.Helper()
	b, err := m.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	out, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestPlanCompatibleChanges(t *testing.T) {
	t.Parallel()
	v1 := &Model{Properties: []Property{
		prop("label", text(64)),
		prop("doc", text(2000)),
		prop("pos", structOfFields(field("x", scalar(TypeInt)), field("memo", text(100)))),
		prop("big", structOfFields(field("memo", text(1500)))),
		prop("arr", arrayOf(2, scalar(TypeInt))),
		prop("num", intRange(0, 10)),
	}}
	l1, _ := publish(t, nil, v1, nil, 0)
	v2 := cloneModel(t, v1)
	v2.Properties[0].DataType = text(1024)          // 在列宽上限内加长：MODIFY COLUMN
	v2.Properties[0].Name = "新名称"                   // 修改显示信息
	v2.Properties[1].DataType = text(MaxTextLength) // prop_ext 中的 text 可加长到 10240
	v2.Properties[2].DataType.Struct.Fields[1].DataType = text(1000)
	v2.Properties[2].DataType.Struct.Fields = append(v2.Properties[2].DataType.Struct.Fields, field("y", scalar(TypeBool)))
	v2.Properties[3].DataType.Struct.Fields = append(v2.Properties[3].DataType.Struct.Fields, field("z", text(1200)))
	v2.Properties[4].DataType = arrayOf(100, scalar(TypeInt))
	v2.Properties[5].DataType = intRange(-5, 20)
	v2.Properties = append(v2.Properties, prop("fresh", scalar(TypeDate)))
	l2, p := publish(t, l1, v2, v1, 0)
	if len(p.Warnings()) != 0 {
		t.Fatalf("兼容修改不应有收紧项：%v", p.Warnings())
	}
	if got := columnNames(p.Added); !reflect.DeepEqual(got, []string{"c_fresh", "c_pos__y"}) {
		t.Fatalf("新增列 %v", got)
	}
	wantWidened := []Column{
		{Name: "c_label", Type: ColumnVarchar, Length: 1024, FirstVersion: 1},
		{Name: "c_pos__memo", Type: ColumnVarchar, Length: 1000, FirstVersion: 1},
	}
	if !reflect.DeepEqual(p.Widened, wantWidened) {
		t.Fatalf("加宽列 %+v", p.Widened)
	}
	// 缩短后列宽保持历史最大。
	v3 := cloneModel(t, v2)
	v3.Properties[0].DataType = text(10)
	l3, p3 := publish(t, l2, v3, v2, 0)
	if !hasIssue(p3.Warnings(), SeverityWarning, RuleTextShortened, "properties.label.data_type") {
		t.Fatalf("缩短应为收紧项：%v", p3.Issues)
	}
	for _, c := range l3.Columns() {
		if c.Name == "c_label" && c.Length != 1024 {
			t.Fatalf("列宽应保持历史最大：%d", c.Length)
		}
	}
}

// TestPlanTextCapRecordedAtFirstPublish 验证列宽上限按首次发布时的阈值记录，修改阈值只影响之后首次发布的属性。
func TestPlanTextCapRecordedAtFirstPublish(t *testing.T) {
	t.Parallel()
	v1 := &Model{Properties: []Property{prop("a", text(64))}}
	l1, _ := publish(t, nil, v1, nil, 2048)
	v2 := &Model{Properties: []Property{prop("a", text(2000)), prop("b", text(100))}}
	l2, p2 := publish(t, l1, v2, v1, 64)
	if got := l2.ExtProperties(); !reflect.DeepEqual(got, []ExtProperty{{Identifier: "b", Encoding: ExtText}}) {
		t.Fatalf("新属性按新阈值写入 prop_ext：%+v", got)
	}
	if !reflect.DeepEqual(columnNames(p2.Widened), []string{"c_a"}) {
		t.Fatalf("旧属性按记录的上限加宽：%+v", p2.Widened)
	}
	v3 := &Model{Properties: []Property{prop("a", text(2049)), prop("b", text(100))}}
	p3, err := l2.Plan(v3, PlanOptions{Previous: v2})
	if err != nil {
		t.Fatal(err)
	}
	if !hasIssue(p3.Errors(), SeverityError, RuleStorageRelocated, "properties.a.data_type") {
		t.Fatalf("超过记录的上限：%v", p3.Issues)
	}
}

func tighteningModel() *Model {
	return &Model{
		Properties: []Property{
			prop("i", intRange(0, 100)),
			prop("unbounded", scalar(TypeLong)),
			prop("f", DataType{Type: TypeDouble, Float: &FloatSpecs{Min: ptr(0.0), Max: ptr(1.0), Step: ptr(0.1)}}),
			prop("e", enumOfValues(1, 2, 3)),
			prop("t", text(64)),
			prop("a", arrayOf(10, intRange(0, 9))),
			prop("s", structOfFields(field("x", intRange(0, 5)))),
			prop("stepped", DataType{Type: TypeInt, Int: &IntSpecs{Step: ptr(int64(2))}}),
		},
		Events:   []Event{{Identifier: "ev", Name: "ev", Level: LevelInfo, Outputs: []Field{field("o", text(10))}}},
		Services: []Service{{Identifier: "sv", Name: "sv", CallType: CallSync, Inputs: []Field{field("in", intRange(0, 9))}}},
	}
}

func TestPlanTightening(t *testing.T) {
	t.Parallel()
	v1 := tighteningModel()
	if !reflect.DeepEqual(v1, cloneModel(t, v1)) {
		t.Fatal("收紧项测试模型与规范 JSON 回读结果不一致")
	}
	l1, _ := publish(t, nil, v1, nil, 0)
	tests := []struct {
		name   string
		mutate func(m *Model)
		rule   string
		path   string
	}{
		{"min 变大", func(m *Model) { m.Properties[0].DataType = intRange(1, 100) }, RuleRangeNarrowed, "properties.i.data_type"},
		{"max 变小", func(m *Model) { m.Properties[0].DataType = intRange(0, 99) }, RuleRangeNarrowed, "properties.i.data_type"},
		{"由不限改为有界", func(m *Model) {
			m.Properties[1].DataType = DataType{Type: TypeLong, Int: &IntSpecs{Max: ptr(int64(5))}}
		}, RuleRangeNarrowed, "properties.unbounded.data_type"},
		{"新增步长", func(m *Model) { m.Properties[0].DataType.Int.Step = ptr(int64(5)) }, RuleRangeNarrowed, "properties.i.data_type"},
		{"修改步长", func(m *Model) { m.Properties[7].DataType.Int.Step = ptr(int64(4)) }, RuleRangeNarrowed, "properties.stepped.data_type"},
		{"浮点范围缩小", func(m *Model) { m.Properties[2].DataType.Float.Max = ptr(0.5) }, RuleRangeNarrowed, "properties.f.data_type"},
		{"删除枚举项", func(m *Model) { m.Properties[3].DataType = enumOfValues(1, 3) }, RuleEnumItemRemoved, "properties.e.data_type"},
		{"缩短文本", func(m *Model) { m.Properties[4].DataType = text(32) }, RuleTextShortened, "properties.t.data_type"},
		{"缩小数组", func(m *Model) { m.Properties[5].DataType.Array.MaxSize = 5 }, RuleArraySizeReduced, "properties.a.data_type"},
		{"数组元素范围缩小", func(m *Model) { m.Properties[5].DataType.Array.Item = intRange(1, 9) }, RuleRangeNarrowed, "properties.a.data_type.item"},
		{"struct 字段范围缩小", func(m *Model) {
			m.Properties[6].DataType.Struct.Fields[0].DataType = intRange(0, 4)
		}, RuleRangeNarrowed, "properties.s.data_type.fields.x.data_type"},
		{"读写改只读", func(m *Model) { m.Properties[0].AccessMode = ReadOnly }, RuleAccessModeNarrowed, "properties.i.access_mode"},
		{"事件级别变化", func(m *Model) { m.Events[0].Level = LevelAlert }, RuleEventLevelChanged, "events.ev.level"},
		{"调用方式变化", func(m *Model) { m.Services[0].CallType = CallAsync }, RuleCallTypeChanged, "services.sv.call_type"},
		{"事件参数缩短", func(m *Model) { m.Events[0].Outputs[0].DataType = text(5) }, RuleTextShortened, "events.ev.outputs.o.data_type"},
		{"服务参数范围缩小", func(m *Model) { m.Services[0].Inputs[0].DataType = intRange(0, 8) }, RuleRangeNarrowed, "services.sv.inputs.in.data_type"},
		{"删除属性", func(m *Model) { m.Properties = m.Properties[1:] }, RuleElementRemoved, "properties.i"},
		{"删除 struct 字段", func(m *Model) {
			m.Properties[6].DataType.Struct.Fields = append(m.Properties[6].DataType.Struct.Fields, field("y", scalar(TypeInt)))
			m.Properties[6].DataType.Struct.Fields = m.Properties[6].DataType.Struct.Fields[1:]
		}, RuleElementRemoved, "properties.s.data_type.fields.x"},
		{"删除参数", func(m *Model) { m.Services[0].Inputs = nil }, RuleElementRemoved, "services.sv.inputs.in"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := tighteningModel()
			tt.mutate(m)
			_, p := publish(t, l1, m, v1, 0)
			if len(p.Warnings()) != 1 || !hasIssue(p.Warnings(), SeverityWarning, tt.rule, tt.path) {
				t.Fatalf("期望恰好一个 %s %s：%v", tt.rule, tt.path, p.Issues)
			}
		})
	}
	// 放宽范围、修改浮点步长（只用于展示）、增加枚举项不是收紧项。
	m := tighteningModel()
	m.Properties[0].DataType = intRange(-1, 101)
	m.Properties[2].DataType.Float.Step = ptr(0.2)
	m.Properties[3].DataType = enumOfValues(1, 2, 3, 4)
	m.Properties[0].AccessMode = ReadWrite
	if _, p := publish(t, l1, m, v1, 0); len(p.Issues) != 0 {
		t.Fatalf("放宽不应产生问题：%v", p.Issues)
	}
}

// TestPlanRemoveAndRevive 覆盖删除即废弃（列保留并占用预算、只警告一次）与以原类型恢复。
func TestPlanRemoveAndRevive(t *testing.T) {
	t.Parallel()
	v1 := &Model{
		Properties: []Property{prop("keep", scalar(TypeBool)), prop("gone", scalar(TypeInt)), prop("arr", arrayOf(1, scalar(TypeInt)))},
		Modules: []Module{{
			Identifier: "m", Name: "m",
			Properties: []Property{prop("p", scalar(TypeInt))},
			Services:   []Service{{Identifier: "s", Name: "s", CallType: CallSync, Inputs: []Field{field("in", scalar(TypeInt))}}},
		}},
	}
	l1, _ := publish(t, nil, v1, nil, 0)
	before := l1.encode()
	v2 := &Model{Properties: []Property{prop("keep", scalar(TypeBool))}}
	l2, p2 := publish(t, l1, v2, v1, 0)
	if !bytes.Equal(before, l1.encode()) {
		t.Fatal("Plan 不应修改原台账")
	}
	wantWarn := []string{"modules.m", "modules.m.properties.p", "modules.m.services.s", "modules.m.services.s.inputs.in", "properties.arr", "properties.gone"}
	var got []string
	for _, is := range p2.Warnings() {
		if is.Rule == RuleElementRemoved {
			got = append(got, is.Path)
		}
	}
	slices.Sort(got)
	if !reflect.DeepEqual(got, wantWarn) {
		t.Fatalf("element_removed 路径 %v", got)
	}
	if p2.RowBytes != 8+1+4+4 || len(l2.ExtProperties()) != 1 {
		t.Fatalf("废弃列与 prop_ext 属性应保留：%d", p2.RowBytes)
	}
	for _, c := range l2.Columns() {
		if c.Deprecated != (c.Name != "c_keep") {
			t.Fatalf("列 %s 的废弃标记 %v", c.Name, c.Deprecated)
		}
	}
	// 再发布一次：已废弃的要素不再警告。
	v3 := &Model{Properties: []Property{prop("keep", scalar(TypeBool)), prop("x", scalar(TypeBool))}}
	l3, p3 := publish(t, l2, v3, v2, 0)
	if len(p3.Warnings()) != 0 {
		t.Fatalf("已废弃的要素不应再警告：%v", p3.Warnings())
	}
	// 以原类型恢复：没有新增列，列取消废弃；恢复后即使约束更窄也不是收紧项。
	v4 := &Model{Properties: []Property{
		prop("keep", scalar(TypeBool)), prop("x", scalar(TypeBool)), prop("gone", intRange(0, 1)),
	}}
	l4, p4 := publish(t, l3, v4, v3, 0)
	if len(p4.Added) != 0 || len(p4.Issues) != 0 {
		t.Fatalf("恢复：新增 %v，问题 %v", p4.Added, p4.Issues)
	}
	for _, c := range l4.Columns() {
		if c.Name == "c_gone" && (c.Deprecated || c.FirstVersion != 1) {
			t.Fatalf("恢复后的列 %+v", c)
		}
	}
	// 以其他类型恢复被拒。
	v5 := &Model{Properties: []Property{prop("keep", scalar(TypeBool)), prop("x", scalar(TypeBool)), prop("arr", scalar(TypeInt))}}
	p5, err := l4.Plan(v5, PlanOptions{Previous: v4})
	if err != nil {
		t.Fatal(err)
	}
	if !hasIssue(p5.Errors(), SeverityError, RuleTypeChanged, "properties.arr.data_type") {
		t.Fatalf("以其他类型恢复：%v", p5.Issues)
	}
}

// TestPlanRemovedDisplayPaths 验证台账中被删除要素的问题路径与模型中的路径一致。
func TestPlanRemovedDisplayPaths(t *testing.T) {
	t.Parallel()
	m := baseModel()
	m.Properties = append(m.Properties, prop("pts", arrayOf(2, structOfFields(field("x", scalar(TypeInt))))))
	m.Modules[0].Services[0].Outputs = []Field{field("res", structOfFields(field("code", scalar(TypeInt))))}
	l1, _ := publish(t, nil, m, nil, 0)
	_, p := publish(t, l1, &Model{}, m, 0)
	elems, warns := walkModel(m), p.Warnings()
	want, got := make([]string, 0, len(elems)), make([]string, 0, len(warns))
	for _, e := range elems {
		want = append(want, e.display)
	}
	for _, is := range warns {
		got = append(got, is.Path)
	}
	slices.Sort(want)
	slices.Sort(got)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("路径不一致\n得到 %v\n期望 %v", got, want)
	}
}

func TestPlanBudgetBoundaries(t *testing.T) {
	t.Parallel()
	// 4092 个属性列（82 个 struct 属性，每个 50 个 bool 字段，最后一个 42 个）恰好用满列数；多一列超限。
	columnsModel := func(n int) *Model {
		m := &Model{}
		for i := 0; n > 0; i++ {
			k := min(n, MaxStructFields)
			fs := make([]Field, 0, k)
			for j := range k {
				fs = append(fs, field("f"+itoa(j), scalar(TypeBool)))
			}
			m.Properties = append(m.Properties, prop("s"+itoa(i), structOfFields(fs...)))
			n -= k
		}
		return m
	}
	// 行长：10 个 VARCHAR(4093)（各 4095 字节）+ n 个 bool。
	rowModel := func(bools int) *Model {
		m := &Model{}
		for i := range 10 {
			m.Properties = append(m.Properties, prop("t"+itoa(i), text(4093)))
		}
		for i := range bools {
			m.Properties = append(m.Properties, prop("b"+itoa(i), scalar(TypeBool)))
		}
		return m
	}
	tests := []struct {
		name     string
		m        *Model
		thr      int
		exceeded bool
		rowBytes int
		columns  int
	}{
		{"4092 列", columnsModel(MaxColumns - 1 - TagColumns), 0, false, 8 + 4092, 4096},
		{"4093 列", columnsModel(MaxColumns - TagColumns), 0, true, 8 + 4093, 4097},
		{"行长 40959", rowModel(1), 4096, false, 40959, 15},
		{"行长 40960", rowModel(2), 4096, true, 40960, 16},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := (&Ledger{}).Plan(tt.m, PlanOptions{TextExtThreshold: tt.thr})
			if err != nil {
				t.Fatal(err)
			}
			if got := hasIssue(p.Issues, SeverityError, RuleBudgetExceeded, ""); got != tt.exceeded {
				t.Fatalf("budget_exceeded = %v：%v", got, p.Issues)
			}
			if p.RowBytes != tt.rowBytes || p.ColumnCount != tt.columns {
				t.Fatalf("行长 %d，列数 %d", p.RowBytes, p.ColumnCount)
			}
		})
	}
}

func TestPlanExtLimit(t *testing.T) {
	t.Parallel()
	arrays := func(prefix string, n int) *Model {
		m := &Model{}
		for i := range n {
			m.Properties = append(m.Properties, prop(prefix+itoa(i), arrayOf(1, scalar(TypeInt))))
		}
		return m
	}
	v1 := arrays("a", MaxExtProperties)
	l1, _ := publish(t, nil, v1, nil, 0)
	if len(l1.ExtProperties()) != MaxExtProperties {
		t.Fatal("1000 个 prop_ext 属性应允许")
	}
	v2 := arrays("a", MaxExtProperties-1)
	v2.Properties = append(v2.Properties, prop("b0", arrayOf(1, scalar(TypeInt))))
	p, err := l1.Plan(v2, PlanOptions{Previous: v1})
	if err != nil {
		t.Fatal(err)
	}
	if !hasIssue(p.Errors(), SeverityError, RuleExtLimitExceeded, "") {
		t.Fatalf("累积 1001 个应超限：%v", p.Errors())
	}
}

func TestPlanLedgerSizeLimit(t *testing.T) {
	t.Parallel()
	// 1000 个写入 prop_ext 的 struct 属性，每个 50 个字段：台账约 5 万个要素，超过 2 MiB。
	m := &Model{}
	for i := range MaxProperties {
		fs := make([]Field, 0, MaxStructFields)
		fs = append(fs, field("memo", text(1100)))
		for j := range MaxStructFields - 1 {
			fs = append(fs, field("field"+itoa(j), scalar(TypeInt)))
		}
		m.Properties = append(m.Properties, prop("property"+itoa(i), structOfFields(fs...)))
	}
	p, err := (&Ledger{}).Plan(m, PlanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasIssue(p.Errors(), SeverityError, RuleLedgerSizeExceeded, "") || p.Next.EncodedBytes() <= MaxLedgerBytes {
		t.Fatalf("台账 %d 字节：%v", p.Next.EncodedBytes(), p.Errors())
	}
}

func TestPlanExtStructValueSize(t *testing.T) {
	t.Parallel()
	// 写入 prop_ext 的 struct：2 + (1 + 3 + 2 + 6L) ≤ 16384，L = 2729 时 16382，L = 2730 时 16388。
	tests := []struct {
		name     string
		l        int
		exceeded bool
	}{
		{"at_limit", 2729, false},
		{"over_limit", 2730, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := &Model{Properties: []Property{prop("s", structOfFields(field("a", text(tt.l))))}}
			p, err := (&Ledger{}).Plan(m, PlanOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if got := hasIssue(p.Errors(), SeverityError, RuleValueSizeExceeded, "properties.s.data_type"); got != tt.exceeded {
				t.Fatalf("L=%d：%v", tt.l, p.Issues)
			}
			// value_size_exceeded 由 Plan 发现时 Next 仍不为 nil（只用于试算展示）。
			if p.Next == nil {
				t.Fatal("Next 不应为 nil")
			}
		})
	}
}

func TestPlanStructuralErrorsOnly(t *testing.T) {
	t.Parallel()
	m := &Model{Properties: []Property{prop("_bad", scalar(TypeInt))}}
	p, err := (&Ledger{}).Plan(m, PlanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if p.Next != nil || !hasIssue(p.Errors(), SeverityError, RuleInvalidIdentifier, "") || p.ColumnCount != 4 {
		t.Fatalf("结构问题：%+v", p)
	}
}

func TestPlanColumnNameConflictWithLedger(t *testing.T) {
	t.Parallel()
	// 构造一份列 c_a 来源为另一要素的台账（正常发布不会出现，防御检查）。
	l, err := UnmarshalLedger([]byte(`{"format":1,"version":1,` +
		`"elements":[{"kind":"property","path":"b","type":"int","storage":"column","firstVersion":1,"lastVersion":1}],` +
		`"columns":[{"name":"c_a","type":"int","firstVersion":1,"source":"b"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	prev := &Model{Properties: []Property{prop("b", scalar(TypeInt))}}
	p, err := l.Plan(&Model{Properties: []Property{prop("a", scalar(TypeInt)), prop("b", scalar(TypeInt))}}, PlanOptions{Previous: prev})
	if err != nil {
		t.Fatal(err)
	}
	if !hasIssue(p.Errors(), SeverityError, RuleColumnNameConflict, "properties.a") {
		t.Fatalf("列名冲突：%v", p.Issues)
	}
}

func TestPlanOptionErrors(t *testing.T) {
	t.Parallel()
	l1, _ := publish(t, nil, &Model{}, nil, 0)
	tests := []struct {
		name string
		l    *Ledger
		m    *Model
		opts PlanOptions
	}{
		{"nil_model", nil, nil, PlanOptions{}},
		{"negative_threshold", nil, &Model{}, PlanOptions{TextExtThreshold: -1}},
		{"threshold_too_large", nil, &Model{}, PlanOptions{TextExtThreshold: MaxTextLength + 1}},
		{"first_publish_with_previous", nil, &Model{}, PlanOptions{Previous: &Model{}}},
		{"republish_without_previous", l1, &Model{}, PlanOptions{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := tt.l.Plan(tt.m, tt.opts); !errors.Is(err, errPlanOptions) {
				t.Fatalf("期望 errPlanOptions，得到 %v", err)
			}
		})
	}
}

func TestPlanIssueOrder(t *testing.T) {
	t.Parallel()
	v1 := &Model{Properties: []Property{prop("a", scalar(TypeInt)), prop("b", scalar(TypeInt))}}
	l1, _ := publish(t, nil, v1, nil, 0)
	v2 := &Model{Properties: []Property{prop("a", scalar(TypeLong))}}
	p, err := l1.Plan(v2, PlanOptions{Previous: v1})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Issues) != 2 || p.Issues[0].Rule != RuleTypeChanged || p.Issues[1].Rule != RuleElementRemoved {
		t.Fatalf("错误应排在收紧项之前：%v", p.Issues)
	}
	if !strings.Contains(p.Issues[1].Message, "b") {
		t.Fatalf("消息 %q", p.Issues[1].Message)
	}
}

// BenchmarkParsePlan1000 测量 1000 个属性（含 struct 与 text）的文档解析与发布规划。
func BenchmarkParsePlan1000(b *testing.B) {
	m := &Model{}
	for i := range MaxProperties {
		switch i % 4 {
		case 0:
			m.Properties = append(m.Properties, prop("p"+itoa(i), structOfFields(field("x", scalar(TypeInt)), field("y", text(32)))))
		case 1:
			m.Properties = append(m.Properties, prop("p"+itoa(i), text(64)))
		default:
			m.Properties = append(m.Properties, prop("p"+itoa(i), intRange(0, 100)))
		}
	}
	doc, err := m.Marshal()
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		parsed, err := ParseCanonical(doc)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := (&Ledger{}).Plan(parsed, PlanOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}

// TestReservedServiceIdentifier 核对保留后缀只影响新服务，历史模型仍可解码、编辑和再发布。
func TestReservedServiceIdentifier(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"x_reply", "X_REPLY", "reply", "x_reply_v2"} {
		t.Run(id, func(t *testing.T) {
			s := Service{Identifier: id, Name: "服务", CallType: CallSync}
			m := &Model{
				Services: []Service{s},
				Modules:  []Module{{Identifier: "pump", Name: "水泵", Services: []Service{s}}},
			}
			raw, err := m.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			previous, err := ParseCanonical(raw)
			if err != nil {
				t.Fatal(err)
			}
			first, err := (&Ledger{}).Plan(m, PlanOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if id == "x_reply" {
				errs := first.Errors()
				if len(errs) != 2 || !hasIssue(errs, SeverityError, RuleReservedServiceIdentifier, "services."+id) ||
					!hasIssue(errs, SeverityError, RuleReservedServiceIdentifier, "modules.pump.services."+id) {
					t.Fatalf("新增服务的错误不符：%v", errs)
				}
			} else if len(first.Errors()) != 0 {
				t.Fatalf("合法标识符被拒绝：%v", first.Errors())
			}

			// 采用旧规则允许持久化的台账，验证既有服务不受新规则约束。
			b, err := first.Next.MarshalJSON()
			if err != nil {
				t.Fatal(err)
			}
			ledger, err := UnmarshalLedger(b)
			if err != nil {
				t.Fatal(err)
			}
			m.Services[0].Name = "新名称"
			publish(t, ledger, m, previous, 0)
		})
	}
}
