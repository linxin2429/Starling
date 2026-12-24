package tsl

import (
	"bytes"
	"errors"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/alink"
)

func compile(t testing.TB, m *Model) *Validator {
	t.Helper()
	v, err := Compile(m)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// checkValueError 断言 err 的错误码与出错位置；code 为 200 表示应成功。
func checkValueError(t *testing.T, err error, code alink.Code, path string) {
	t.Helper()
	if code == alink.CodeOK {
		if err != nil {
			t.Fatalf("应通过：%v", err)
		}
		return
	}
	var e *ValueError
	if !errors.As(err, &e) || e.Code != code || e.Path != path || e.Message == "" {
		t.Fatalf("错误 = %v，期望 %d，位置 %q", err, code, path)
	}
}

func longRange(minV, maxV, step *int64) DataType {
	return DataType{Type: TypeLong, Int: &IntSpecs{Min: minV, Max: maxV, Step: step}}
}

func TestValidatorScalar(t *testing.T) {
	t.Parallel()
	const ok, typ, rng = 200, 6102, 6103
	enum := enumOfValues(1, -3)
	stepped := DataType{Type: TypeInt, Int: &IntSpecs{Min: ptr(int64(3)), Step: ptr(int64(5))}}
	bounded := DataType{Type: TypeDouble, Float: &FloatSpecs{Min: ptr(-1.5), Max: ptr(2.5), Step: ptr(1.0)}}
	tests := []struct {
		name string
		dt   DataType
		in   string
		code alink.Code
		want string // 规范化 JSON
	}{
		{"int", scalar(TypeInt), `-12`, ok, `-12`},
		{"int 前后空白", scalar(TypeInt), " 1\n", ok, `1`},
		{"int 负零", scalar(TypeInt), `-0`, ok, `0`},
		{"int 上界", scalar(TypeInt), `2147483647`, ok, `2147483647`},
		{"int 溢出", scalar(TypeInt), `2147483648`, rng, ""},
		{"int 远超 64 位", scalar(TypeInt), `99999999999999999999`, rng, ""},
		{"int 小数写法", scalar(TypeInt), `2.0`, typ, ""},
		{"int 指数写法", scalar(TypeInt), `1e3`, typ, ""},
		{"int 字符串", scalar(TypeInt), `"1"`, typ, ""},
		{"int 布尔", scalar(TypeInt), `true`, typ, ""},
		{"null", scalar(TypeInt), `null`, typ, ""},
		{"对象", scalar(TypeInt), `{"value":1}`, typ, ""},
		{"空输入", scalar(TypeInt), ``, typ, ""},
		{"非法 JSON", scalar(TypeInt), `01`, typ, ""},
		{"多余内容", scalar(TypeInt), `1 2`, typ, ""},
		{"范围下界", intRange(0, 10), `0`, ok, `0`},
		{"小于范围", intRange(0, 10), `-1`, rng, ""},
		{"大于范围", intRange(0, 10), `11`, rng, ""},
		{"步长相对 min", stepped, `13`, ok, `13`},
		{"不符合步长", stepped, `15`, rng, ""},

		{"long 数值", scalar(TypeLong), `9007199254740991`, ok, `9007199254740991`},
		{"long 超出安全范围的数值", scalar(TypeLong), `9007199254740993`, ok, `"9007199254740993"`},
		{"long 字符串", scalar(TypeLong), `"-9223372036854775808"`, ok, `"-9223372036854775808"`},
		{"long 小值字符串", scalar(TypeLong), `"12"`, ok, `12`},
		{"long 字符串溢出", scalar(TypeLong), `"9223372036854775808"`, rng, ""},
		{"long 字符串带正号", scalar(TypeLong), `"+1"`, typ, ""},
		{"long 空字符串", scalar(TypeLong), `""`, typ, ""},
		{"long 只有负号", scalar(TypeLong), `"-"`, typ, ""},
		{"long 没有 min 的步长", longRange(nil, nil, ptr(int64(7))), `-14`, ok, `-14`},
		{"long 没有 min 时不符合步长", longRange(nil, nil, ptr(int64(7))), `-13`, rng, ""},
		{
			"long 跨度超过 int64 的步长", longRange(ptr(int64(math.MinInt64)), nil, ptr(int64(math.MaxInt64))),
			`9223372036854775806`, ok, `"9223372036854775806"`,
		},
		{
			"long 跨度超过 int64 时不符合步长", longRange(ptr(int64(math.MinInt64)), nil, ptr(int64(math.MaxInt64))),
			`"9223372036854775807"`, rng, "",
		},

		{"date", scalar(TypeDate), `1731045600000`, ok, `1731045600000`},
		{"date 字符串", scalar(TypeDate), `"1731045600000"`, ok, `1731045600000`},
		{"date 日期文本", scalar(TypeDate), `"2024-11-08"`, typ, ""},

		{"enum", enum, `-3`, ok, `-3`},
		{"enum 不在集合", enum, `2`, rng, ""},
		{"enum 字符串", enum, `"1"`, typ, ""},

		{"double 整数", scalar(TypeDouble), `23`, ok, `23`},
		{"double 小数", scalar(TypeDouble), `23.50`, ok, `23.5`},
		{"double 溢出", scalar(TypeDouble), `1e400`, rng, ""},
		{"double 字符串", scalar(TypeDouble), `"1"`, typ, ""},
		{"double 上界", bounded, `2.5`, ok, `2.5`},
		{"double 大于上界", bounded, `2.6`, rng, ""},
		{"double 小于下界", bounded, `-1.6`, rng, ""},
		{"double 的步长只用于展示", bounded, `0.3`, ok, `0.3`},
		{"double 最长的写法", scalar(TypeDouble), `-0.0000012345678901234567`, ok, `-1.2345678901234567e-6`},
		{"float", scalar(TypeFloat), `3.4028234663852886e38`, ok, `3.4028234663852886e+38`},
		{"float 超出单精度", scalar(TypeFloat), `3.5e38`, rng, ""},

		{"bool", scalar(TypeBool), `true`, ok, `true`},
		{"bool 0", scalar(TypeBool), `0`, ok, `false`},
		{"bool 1", scalar(TypeBool), `1`, ok, `true`},
		{"bool 2", scalar(TypeBool), `2`, typ, ""},
		{"bool 字符串", scalar(TypeBool), `"true"`, typ, ""},

		{"text", text(6), `"中\u6587"`, ok, `"中文"`},
		{"text 按字节计长度", text(5), `"中文"`, rng, ""},
		{"text 转义", text(6), `"\"\\\u0001\/<"`, ok, `"\"\\\u0001/<"`},
		{"text 数值", text(6), `1`, typ, ""},
		{"text 非法 UTF-8", text(6), "\"\xff\"", typ, ""},
		{"text 孤立代理项", text(6), `"\ud800"`, typ, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			v := compile(t, &Model{Properties: []Property{prop("p", tt.dt)}})
			val, err := v.Property("p", []byte(tt.in))
			checkValueError(t, err, tt.code, "")
			if err != nil {
				if val.Type != 0 {
					t.Fatalf("出错时应返回零值：%+v", val)
				}
				return
			}
			if got := string(val.AppendJSON(nil)); got != tt.want || val.Type != tt.dt.Type {
				t.Fatalf("规范化取值 = %s（%v），期望 %s", got, val.Type, tt.want)
			}
		})
	}
}

func TestValidatorComposite(t *testing.T) {
	t.Parallel()
	pos := structOfFields(field("x", intRange(0, 10)), field("on", scalar(TypeBool)), field("s", text(4)))
	m := &Model{Properties: []Property{
		prop("pos", pos), prop("list", arrayOf(2, pos)), prop("nums", arrayOf(3, scalar(TypeLong))),
	}}
	const ok, typ, rng = 200, 6102, 6103
	tests := []struct {
		name, id, in string
		code         alink.Code
		path         string
		want         string
	}{
		{"struct，保持字段次序", "pos", ` { "s" : "a", "x" : 1, "on": 1 } `, ok, "", `{"s":"a","x":1,"on":true}`},
		{"struct 缺少字段", "pos", `{"on":false}`, ok, "", `{"on":false}`},
		{"struct 空对象", "pos", `{}`, ok, "", `{}`},
		{"struct 转义写法的键", "pos", `{"\u0078":2}`, ok, "", `{"x":2}`},
		{"struct 未定义的字段", "pos", `{"x":1,"y":2}`, typ, "y", ""},
		{"struct 字段名区分大小写", "pos", `{"X":1}`, typ, "X", ""},
		{"struct 字段类型错误", "pos", `{"x":"1"}`, typ, "x", ""},
		{"struct 字段为 null", "pos", `{"x":null}`, typ, "x", ""},
		{"struct 字段超出范围", "pos", `{"on":true,"x":11}`, rng, "x", ""},
		{"struct 重复的键", "pos", `{"x":1,"x":2}`, typ, "", ""},
		{"struct 不是对象", "pos", `[1]`, typ, "", ""},
		{"struct 未结束", "pos", `{"x":1`, typ, "", ""},
		{"struct 键不合法", "pos", `{1:1}`, typ, "", ""},
		{"struct 字段值不合法", "pos", `{"x":}`, typ, "x", ""},
		{"struct 多余内容", "pos", `{} {}`, typ, "", ""},
		{"空输入", "pos", ``, typ, "", ""},

		{"array", "nums", `[1, "9007199254740993" ,3]`, ok, "", `[1,"9007199254740993",3]`},
		{"array 为空", "nums", `[]`, ok, "", `[]`},
		{"array 过长", "nums", `[1,2,3,4]`, rng, "", ""},
		{"array 元素类型错误", "nums", `[1,true]`, typ, "[1]", ""},
		{"array 不是数组", "nums", `{}`, typ, "", ""},
		{"array 未结束", "nums", `[1,2`, typ, "[2]", ""},
		{"struct 数组", "list", `[{"x":1},{}]`, ok, "", `[{"x":1},{}]`},
		{"struct 数组的字段超出范围", "list", `[{"x":1},{"s":"abcde"}]`, rng, "[1].s", ""},
	}
	v := compile(t, m)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			val, err := v.Property(tt.id, []byte(tt.in))
			checkValueError(t, err, tt.code, tt.path)
			if got := string(val.AppendJSON(nil)); got != tt.want {
				t.Fatalf("规范化取值 = %s，期望 %s", got, tt.want)
			}
		})
	}
}

func TestValidatorElements(t *testing.T) {
	t.Parallel()
	m := baseModel()
	m.Properties[1].AccessMode = ReadOnly
	m.Properties[0].AccessMode = ReadWrite
	v := compile(t, m)

	for id, want := range map[string]bool{"count": true, "pump:speed": true, "speed": false, "pump": false, "Count": false, "": false} {
		if v.HasProperty(id) != want {
			t.Errorf("HasProperty(%q) ≠ %v", id, want)
		}
	}
	_, err := v.Property("speed", []byte(`1`))
	checkValueError(t, err, 6101, "")
	_, err = v.Property("pump:speed", []byte(`1`))
	checkValueError(t, err, 200, "")
	_, err = v.WritableProperty("nope", []byte(`1`))
	checkValueError(t, err, 6101, "")
	_, err = v.WritableProperty("count", []byte(`"x"`)) // 只读先于取值判定
	checkValueError(t, err, 6104, "")
	_, err = v.WritableProperty("temperature", []byte(`126`))
	checkValueError(t, err, 6103, "")
	val, err := v.WritableProperty("temperature", []byte(`20`))
	checkValueError(t, err, 200, "")
	if val.Float != 20 {
		t.Fatalf("取值 = %+v", val)
	}

	level, params, err := v.Event("overheat", []byte(`{"temp": 90}`))
	checkValueError(t, err, 200, "")
	if level != LevelAlert || string(params) != `{"temp":90}` {
		t.Fatalf("事件 = %v，%s", level, params)
	}
	_, params, err = v.Event("pump:dry", []byte(`{}`)) // 没有输出参数的事件
	checkValueError(t, err, 200, "")
	if string(params) != `{}` {
		t.Fatalf("参数 = %s", params)
	}
	_, _, err = v.Event("dry", []byte(`{}`))
	checkValueError(t, err, 6105, "")
	_, _, err = v.Event("overheat", []byte(`{"temp":"x"}`))
	checkValueError(t, err, 6106, "temp")
	_, _, err = v.Event("overheat", []byte(`[]`))
	checkValueError(t, err, 6106, "")

	call, params, err := v.ServiceInputs("reboot", []byte(`{"delay":5}`))
	checkValueError(t, err, 200, "")
	if call != CallAsync || string(params) != `{"delay":5}` {
		t.Fatalf("服务 = %v，%s", call, params)
	}
	_, _, err = v.ServiceInputs("start", []byte(`{}`))
	checkValueError(t, err, 6107, "")
	_, _, err = v.ServiceInputs("reboot", []byte(`{"delay":61}`)) // 参数超出范围同样是 6108
	checkValueError(t, err, 6108, "delay")
	params, err = v.ServiceOutputs("reboot", []byte(`{"ok":1}`))
	checkValueError(t, err, 200, "")
	if string(params) != `{"ok":true}` {
		t.Fatalf("输出 = %s", params)
	}
	_, err = v.ServiceOutputs("start", []byte(`{}`))
	checkValueError(t, err, 6107, "")
	_, err = v.ServiceOutputs("reboot", []byte(`{"delay":1}`))
	checkValueError(t, err, 6108, "delay")
}

func TestValidatorBoolAsInt(t *testing.T) {
	t.Parallel()
	on := field("on", scalar(TypeBool))
	v := compile(t, &Model{
		Properties: []Property{
			prop("on", scalar(TypeBool)), prop("pos", structOfFields(on)), prop("list", arrayOf(3, scalar(TypeBool))),
		},
		Services: []Service{{Identifier: "set", Name: "s", CallType: CallSync, Inputs: []Field{on}}},
	})
	ints := v.BoolAsInt()
	for _, tt := range []struct{ id, in, bools, ints string }{
		{"on", `true`, `true`, `1`},
		{"on", `0`, `false`, `0`},
		{"pos", `{"on":true}`, `{"on":true}`, `{"on":1}`},
		{"list", `[true,0,1]`, `[true,false,true]`, `[1,0,1]`},
	} {
		a, errA := v.Property(tt.id, []byte(tt.in))
		b, errB := ints.Property(tt.id, []byte(tt.in))
		if errA != nil || errB != nil || string(a.AppendJSON(nil)) != tt.bools || string(b.AppendJSON(nil)) != tt.ints {
			t.Errorf("%s = %s → %s、%s，%v、%v", tt.id, tt.in, a.AppendJSON(nil), b.AppendJSON(nil), errA, errB)
		}
	}
	if _, params, err := ints.ServiceInputs("set", []byte(`{"on":false}`)); err != nil || string(params) != `{"on":0}` {
		t.Errorf("服务参数 = %s，%v", params, err)
	}
}

func TestCompileRejectsInvalidModel(t *testing.T) {
	t.Parallel()
	_, err := Compile(&Model{Properties: []Property{prop("p", DataType{Type: TypeEnum})}})
	assertRule(t, err, RuleRequired, "properties.p.data_type")
	_, err = Compile(nil)
	assertRule(t, err, RuleRequired, "")
}

func TestValueErrorText(t *testing.T) {
	t.Parallel()
	v := compile(t, &Model{Properties: []Property{prop("pos", structOfFields(field("x", scalar(TypeInt))))}})
	_, err := v.Property("pos", []byte(`{"x":"secret"}`))
	if got := err.Error(); got != "tsl: 6102: pos.x: 须为整数" {
		t.Fatalf("错误文本 = %s", got)
	}
	// 标识符与字段名来自设备，截断后进入错误
	long := strings.Repeat("长", 100)
	for _, err := range []error{
		func() error { _, err := v.Property(long, []byte(`1`)); return err }(),
		func() error { _, err := v.Property("pos", []byte(`{"`+long+`":1}`)); return err }(),
	} {
		if len(err.Error()) > 200 {
			t.Errorf("错误文本过长：%d 字节", len(err.Error()))
		}
	}
}

// 与发布时的存储规划对照：每种类型取发布规则允许的最大约束，边界取值通过校验，且放得下规划出的列。
func TestValidatorMatchesPlan(t *testing.T) {
	t.Parallel()
	maxText := strings.Repeat("\x01", 1024)
	tests := []struct {
		dt     DataType
		accept []string
		reject []string
	}{
		{intRange(math.MinInt32, math.MaxInt32), []string{"-2147483648", "2147483647"}, []string{"-2147483649"}},
		{scalar(TypeLong), []string{`"-9223372036854775808"`, "9223372036854775807"}, []string{"9223372036854775808"}},
		{scalar(TypeFloat), []string{"-3.4028234663852886e38"}, []string{"3.4028235677973366e38"}},
		{scalar(TypeDouble), []string{"-1.7976931348623157e308"}, []string{"1.8e308"}},
		{enumOfValues(math.MinInt32, math.MaxInt32), []string{"-2147483648", "2147483647"}, []string{"0"}},
		{text(1024), []string{string(appendJSONString(nil, maxText))}, []string{`"` + strings.Repeat("a", 1025) + `"`}},
	}
	for _, tt := range tests {
		m := &Model{Properties: []Property{prop("p", tt.dt)}}
		next, _ := publish(t, nil, m, nil, 0)
		col := next.Columns()[0]
		v := compile(t, m)
		for _, in := range tt.accept {
			val, err := v.Property("p", []byte(in))
			if err != nil {
				t.Errorf("%v 应接受：%v", tt.dt.Type, err)
				continue
			}
			if col.Type == ColumnVarchar && len(val.Text) > col.Length {
				t.Errorf("text 取值 %d 字节，列宽 %d", len(val.Text), col.Length)
			}
			if n := int64(len(val.AppendJSON(nil))); n > worstValueBytes(&tt.dt) {
				t.Errorf("%v 的规范化取值 %d 字节，超过最坏长度", tt.dt.Type, n)
			}
		}
		for _, in := range tt.reject {
			_, err := v.Property("p", []byte(in))
			checkValueError(t, err, 6103, "")
		}
	}
}

// 估计值供缓存按大小淘汰，与实际占用相差不超过一倍即可。
func TestValidatorSize(t *testing.T) { //nolint:paralleltest // 测量堆占用，不能与其他用例并行
	docs := map[string]*Model{"50 个标量属性": {}, "枚举与 struct": {}}
	for i := range 50 {
		p := prop("property_"+itoa(i), DataType{Type: TypeInt, Int: &IntSpecs{Min: ptr(int64(0)), Max: ptr(int64(9)), Unit: "rpm"}})
		docs["50 个标量属性"].Properties = append(docs["50 个标量属性"].Properties, p)
		p = prop("property_"+itoa(i), structOfFields(field("alpha", enumOfValues(1, 2, 3, 4, 5, 6)), field("beta", text(10))))
		docs["枚举与 struct"].Properties = append(docs["枚举与 struct"].Properties, p)
	}
	for name, m := range docs {
		doc, err := m.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		const n = 200
		list := make([]*Validator, n)
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		for i := range list {
			parsed, err := ParseCanonical(doc)
			if err != nil {
				t.Fatal(err)
			}
			list[i] = compile(t, parsed)
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		actual := (float64(after.HeapAlloc) - float64(before.HeapAlloc)) / n
		ratio := float64(list[0].Size()) / actual
		t.Logf("%s：文档 %d 字节，实际 %.0f 字节，估计 %d 字节", name, len(doc), actual, list[0].Size())
		if ratio < 0.5 || ratio > 2 {
			t.Errorf("%s：估计值与实际占用之比为 %.2f", name, ratio)
		}
		runtime.KeepAlive(list)
	}
}

// FuzzValidator 以任意模型与任意取值断言：错误一定是带 6101～6108 的 *ValueError；通过的取值规范化后不超过最坏长度，
// 再次校验得到相同的结果；上报与设置的判定一致。
func FuzzValidator(f *testing.F) {
	for _, s := range []string{
		`1`, `"9007199254740993"`, `-0.0000012345678901234567`, `true`, `"a\u0001"`, `{"a":1,"b":"x"}`, `[1,2,{"a":true}]`,
		`[{"a":0.1},{}]`, `null`, `{"a":1}{`,
	} {
		f.Add([]byte{2, 1, 0, 0, 3, 1, 8, 2}, []byte(s))
		f.Add([]byte{4, 0, 1, 9, 2, 0, 1, 1, 2, 1, 9, 3, 1, 10, 2, 8, 1}, []byte(s))
	}
	f.Fuzz(func(t *testing.T, model, raw []byte) {
		m := genModel(model)
		v, err := Compile(m)
		if err != nil {
			return
		}
		for i := range m.Properties {
			p := &m.Properties[i]
			val, err := v.Property(p.Identifier, raw)
			_, setErr := v.WritableProperty(p.Identifier, raw)
			if p.AccessMode == ReadWrite && (err == nil) != (setErr == nil) {
				t.Fatalf("上报与设置的判定不同：%v、%v", err, setErr)
			}
			if err != nil {
				checkFuzzError(t, err, alink.CodePropertyType, alink.CodePropertyRange)
				continue
			}
			checkNormalized(t, raw, val, &p.DataType, func(b []byte) (Value, error) { return v.Property(p.Identifier, b) })
		}
		for i := range m.Services {
			s := &m.Services[i]
			_, out, err := v.ServiceInputs(s.Identifier, raw)
			if err != nil {
				checkFuzzError(t, err, alink.CodeServiceParams)
				continue
			}
			dt := structOfFields(s.Inputs...)
			checkNormalized(t, raw, Value{Type: TypeStruct, JSON: out}, &dt, func(b []byte) (Value, error) {
				_, again, err := v.ServiceInputs(s.Identifier, b)
				return Value{Type: TypeStruct, JSON: again}, err
			})
		}
	})
}

func checkFuzzError(t *testing.T, err error, allowed ...alink.Code) {
	t.Helper()
	var e *ValueError
	if !errors.As(err, &e) || e.Message == "" {
		t.Fatalf("未声明的错误：%v", err)
	}
	for _, c := range allowed {
		if e.Code == c {
			return
		}
	}
	t.Fatalf("错误码不在允许范围：%v", err)
}

func checkNormalized(t *testing.T, raw []byte, val Value, dt *DataType, again func([]byte) (Value, error)) {
	t.Helper()
	b := val.AppendJSON(nil)
	if int64(len(b)) > worstValueBytes(dt) {
		t.Fatalf("规范化取值 %d 字节，超过最坏长度 %d：%s", len(b), worstValueBytes(dt), strconv.Quote(string(raw)))
	}
	val2, err := again(b)
	if err != nil {
		t.Fatalf("规范化取值不能通过校验：%s：%v", b, err)
	}
	if b2 := val2.AppendJSON(nil); !bytes.Equal(b2, b) {
		t.Fatalf("规范化不稳定：%s 与 %s", b, b2)
	}
}

func BenchmarkValidatorProperty(b *testing.B) {
	v := compile(b, baseModel())
	for _, bm := range []struct{ name, id, in string }{
		{"标量", "temperature", `23.5`},
		{"struct", "location", `{"lng":121.47,"lat":31.23}`},
	} {
		b.Run(bm.name, func(b *testing.B) {
			raw := []byte(bm.in)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := v.Property(bm.id, raw); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
