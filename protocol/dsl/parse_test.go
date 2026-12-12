package dsl

import (
	"strings"
	"testing"
)

// TestParseCanonical 覆盖文法的每条产生式、优先级、括号、转义与前缀，断言规范形式，且规范形式是不动点。
func TestParseCanonical(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, src, want string
		fw              bool
	}{
		{name: "枚举裸值", src: "state = STATE_ONLINE", want: "state = STATE_ONLINE"},
		{name: "无空白", src: "state=STATE_ONLINE", want: "state = STATE_ONLINE"},
		{name: "空格与制表符", src: "\t state\t!=\tSTATE_DISABLED \t", want: "state != STATE_DISABLED"},
		{name: "存在判断", src: "tags.region:*", want: "tags.region : *"},
		{name: "动态键含大写与数字", src: `tags.Region_1="sh"`, want: `tags.Region_1 = "sh"`},
		{name: "动态键以下划线开头、空字符串", src: `tags._x != ""`, want: `tags._x != ""`},
		{name: "动态键 64 字节", src: `tags.` + strings.Repeat("k", 64) + `="v"`, want: `tags.` + strings.Repeat("k", 64) + ` = "v"`},
		{
			name: "设计示例",
			src:  `product_key="a1B2c3D4e5F" AND tags.region="sh" AND state=STATE_ONLINE`,
			want: `product_key = "a1B2c3D4e5F" AND tags.region = "sh" AND state = STATE_ONLINE`,
		},
		{
			name: "OR 高于 AND",
			src:  `state=STATE_ONLINE AND tags.a="1" OR tags.b="2"`,
			want: `state = STATE_ONLINE AND (tags.a = "1" OR tags.b = "2")`,
		},
		{
			name: "OR 在前",
			src:  `tags.a="1" OR tags.b="2" AND tags.c="3"`,
			want: `(tags.a = "1" OR tags.b = "2") AND tags.c = "3"`,
		},
		{
			name: "括号改变优先级",
			src:  `(state=STATE_ONLINE AND tags.a="1") OR tags.b="2"`,
			want: `(state = STATE_ONLINE AND tags.a = "1") OR tags.b = "2"`,
		},
		{name: "多余括号", src: `((tags.a="1"))`, want: `tags.a = "1"`},
		{name: "括号内空白", src: `( tags.a="1" )`, want: `tags.a = "1"`},
		{
			name: "AND 可结合",
			src:  `tags.a="1" AND (tags.b="2" AND tags.c="3")`,
			want: `tags.a = "1" AND tags.b = "2" AND tags.c = "3"`,
		},
		{
			name: "OR 可结合",
			src:  `tags.a="1" OR (tags.b="2" OR tags.c="3")`,
			want: `tags.a = "1" OR tags.b = "2" OR tags.c = "3"`,
		},
		{name: "NOT", src: `NOT tags.a="1"`, want: `NOT tags.a = "1"`},
		{name: "NOT 紧跟括号", src: `NOT(tags.a="1")`, want: `NOT tags.a = "1"`},
		{name: "NOT 复合表达式", src: `NOT (tags.a="1" OR tags.b="2")`, want: `NOT (tags.a = "1" OR tags.b = "2")`},
		{name: "NOT 下的 NOT", src: `NOT (NOT tags.a="1")`, want: `NOT (NOT tags.a = "1")`},
		{name: "NOT 高于 OR", src: `NOT tags.a="1" OR tags.b="2"`, want: `NOT tags.a = "1" OR tags.b = "2"`},
		{name: "NOT 与 AND", src: `NOT tags.a="1" AND NOT tags.b="2"`, want: `NOT tags.a = "1" AND NOT tags.b = "2"`},
		{name: "关键字紧邻引号", src: `tags.a="1"AND tags.b="2"`, want: `tags.a = "1" AND tags.b = "2"`},
		{name: "关键字紧邻括号", src: `(tags.a="1")OR(tags.b="2")`, want: `tags.a = "1" OR tags.b = "2"`},
		{name: "转义引号与反斜杠", src: `display_name = "a\"b\\c"`, want: `display_name = "a\"b\\c"`},
		{name: "前缀", src: `display_name = "ab*"`, want: `display_name = "ab*"`},
		{name: "末尾字面星号", src: `display_name = "ab\*"`, want: `display_name = "ab\*"`},
		{name: "中间转义星号去掉转义", src: `display_name = "a\*b"`, want: `display_name = "a*b"`},
		{name: "中间星号", src: `display_name = "a*b"`, want: `display_name = "a*b"`},
		{name: "字面星号后接前缀", src: `display_name = "ab\**"`, want: `display_name = "ab\**"`},
		{name: "多字节与空格", src: `display_name = "上海 *"`, want: `display_name = "上海 *"`},
		{name: "空字符串", src: `display_name = ""`, want: `display_name = ""`},
		{name: "deviceName 前缀", src: `device_name = "dev-*"`, want: `device_name = "dev-*"`},
		{name: "deviceName", src: `device_name != "dev-0001"`, want: `device_name != "dev-0001"`},
		{name: "设备资源名", src: `name = "devices/` + uuidA + `"`, want: `name = "devices/` + uuidA + `"`},
		{name: "分组资源名", src: `group = "deviceGroups/` + uuidB + `"`, want: `group = "deviceGroups/` + uuidB + `"`},
		{name: "部门", src: `department != "departments/` + uuidA + `"`, want: `department != "departments/` + uuidA + `"`},
		{name: "时间", src: `create_time >= "2024-01-01T00:00:00Z"`, want: `create_time >= "2024-01-01T00:00:00Z"`},
		{
			name: "时间带偏移与小数秒", src: `activate_time<"2024-01-01T08:00:00.5+08:00"`,
			want: `activate_time < "2024-01-01T08:00:00.5+08:00"`,
		},
		{name: "时间 <=", src: `create_time<="2024-01-01T00:00:00Z"`, want: `create_time <= "2024-01-01T00:00:00Z"`},
		{name: "时间 >", src: `create_time>"2024-01-01T00:00:00Z"`, want: `create_time > "2024-01-01T00:00:00Z"`},
		{name: "版本", src: `firmware_version >= "1.2.0-rc1+b7"`, want: `firmware_version >= "1.2.0-rc1+b7"`, fw: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := deviceSchema(tt.fw)
			f := mustParse(t, s, tt.src)
			if got := f.String(); got != tt.want {
				t.Fatalf("String = %s\n期望      %s", got, tt.want)
			}
			if again := mustParse(t, s, tt.want).String(); again != tt.want {
				t.Fatalf("规范形式不是不动点：%s → %s", tt.want, again)
			}
		})
	}
}

func TestParseEmpty(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, src string }{
		{name: "空串", src: ""},
		{name: "空格", src: " "},
		{name: "空格与制表符", src: "\t \t"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f, err := Parse(tt.src, deviceSchema(false))
			if f != nil || err != nil {
				t.Fatalf("Parse(%q) = (%v, %v)，期望 (nil, nil)", tt.src, f, err)
			}
		})
	}
	var f *Filter
	if f.String() != "" || (&Filter{}).String() != "" {
		t.Fatal("空 Filter 的 String 应为空串")
	}
}

func TestParseAST(t *testing.T) {
	t.Parallel()
	f := mustParse(t, deviceSchema(false), `tags.a="1" AND tags.b:* OR NOT display_name="x\**"`)
	if f.Comparisons != 3 {
		t.Fatalf("Comparisons = %d", f.Comparisons)
	}
	and, ok := f.Root.(*And)
	if !ok || and.Pos() != 0 {
		t.Fatalf("根应为位于 0 的 And：%#v", f.Root)
	}
	a, ok := and.Left.(*Compare)
	if !ok || a.Field != "tags" || a.Key != "a" || a.Op != OpEq || a.Value != (Value{Kind: ValueString, Text: "1"}) || a.Pos() != 0 {
		t.Fatalf("左操作数 %#v", and.Left)
	}
	or, ok := and.Right.(*Or)
	if !ok || or.Pos() != 15 {
		t.Fatalf("右操作数应为位于 15 的 Or：%#v", and.Right)
	}
	b, ok := or.Left.(*Compare)
	if !ok || b.Key != "b" || b.Op != OpHas || b.Value != (Value{Kind: ValueAny}) {
		t.Fatalf("Or 左操作数 %#v", or.Left)
	}
	not, ok := or.Right.(*Not)
	if !ok || not.Pos() != 27 {
		t.Fatalf("Or 右操作数应为位于 27 的 Not：%#v", or.Right)
	}
	c, ok := not.X.(*Compare)
	if !ok || c.Field != "display_name" || c.Key != "" || c.Pos() != 31 || c.Value != (Value{Kind: ValueString, Text: "x*", Prefix: true}) {
		t.Fatalf("Not 操作数 %#v", not.X)
	}
	e := mustParse(t, deviceSchema(false), `state=STATE_SLEEPING`).Root.(*Compare)
	if e.Value != (Value{Kind: ValueBare, Text: "STATE_SLEEPING"}) {
		t.Fatalf("枚举取值 %#v", e.Value)
	}
}

func TestParseErrors(t *testing.T) {
	t.Parallel()
	upper := strings.ToUpper(uuidA)
	tests := []struct {
		name, src, rule string
		pos             int // -1 表示不比较
		fw              bool
	}{
		// 文法
		{name: "缺少运算符", src: "state", rule: RuleSyntax, pos: 5},
		{name: "缺少取值", src: "state =", rule: RuleSyntax, pos: 7},
		{name: "缺少字段", src: "= STATE_ONLINE", rule: RuleSyntax, pos: 0},
		{name: "数值字面量", src: "state = 1", rule: RuleSyntax, pos: 8},
		{name: "双等号", src: "state == STATE_ONLINE", rule: RuleSyntax, pos: 7},
		{name: "隐式 AND", src: `tags.a="1" tags.b="2"`, rule: RuleSyntax, pos: 11},
		{name: "减号取反", src: "-state=STATE_ONLINE", rule: RuleSyntax, pos: 0},
		{name: "小写关键字", src: `tags.a="1" and tags.b="2"`, rule: RuleSyntax, pos: 11},
		{name: "缺少右括号", src: `(tags.a="1"`, rule: RuleSyntax, pos: 11},
		{name: "多余右括号", src: `tags.a="1")`, rule: RuleSyntax, pos: 10},
		{name: "空括号", src: `tags.a="1" AND ()`, rule: RuleSyntax, pos: 16},
		{name: "连续 NOT", src: `NOT NOT tags.a="1"`, rule: RuleSyntax, pos: 4},
		{name: "NOT 未分隔", src: `NOTtags.a="1"`, rule: RuleSyntax, pos: 0},
		{name: "结尾的 AND", src: `tags.a="1" AND`, rule: RuleSyntax, pos: 14},
		{name: "结尾的 OR", src: `tags.a = "x" OR`, rule: RuleSyntax, pos: 15},
		{name: "叹号", src: `!tags.a="1"`, rule: RuleSyntax, pos: 0},
		{name: "单个叹号运算符", src: `tags.a ! "x"`, rule: RuleSyntax, pos: 7},
		{name: "单引号", src: `tags.a = 'x'`, rule: RuleSyntax, pos: 9},
		{name: "字符串未结束", src: `display_name = "abc`, rule: RuleSyntax, pos: 15},
		{name: "反斜杠在结尾", src: `display_name = "abc\`, rule: RuleSyntax, pos: 19},
		{name: "不支持的转义", src: `display_name = "a\nb"`, rule: RuleSyntax, pos: 17},
		{name: "控制字符", src: "display_name = \"a\x01\"", rule: RuleSyntax, pos: 17},
		{name: "制表符在字符串内", src: "display_name = \"a\tb\"", rule: RuleSyntax, pos: 17},
		{name: "C1 控制字符", src: "display_name = \"a\u0085\"", rule: RuleSyntax, pos: 17},
		{name: "非法 UTF-8", src: "display_name = \"a\xff\"", rule: RuleSyntax, pos: 17},
		{name: "函数调用", src: `fn(x)`, rule: RuleSyntax, pos: 2},
		{name: "字段名大写", src: `State=STATE_ONLINE`, rule: RuleSyntax, pos: 0},
		{name: "字段名以数字开头", src: `1state=STATE_ONLINE`, rule: RuleSyntax, pos: 0},
		{name: "字段名中间含大写", src: `staTe=STATE_ONLINE`, rule: RuleSyntax, pos: 0},
		{name: "空动态键", src: `tags.="x"`, rule: RuleSyntax, pos: 5},
		{name: "动态键以数字开头", src: `tags.1a="x"`, rule: RuleSyntax, pos: 5},
		{name: "动态键 65 字节", src: `tags.` + strings.Repeat("k", 65) + `="x"`, rule: RuleSyntax, pos: 5},
		{name: "换行不是空白", src: "tags.a=\"1\"\nAND tags.b=\"2\"", rule: RuleSyntax, pos: 10},
		{name: "裸值后接点", src: "state=STATE_ONLINE.x", rule: RuleSyntax, pos: 18},
		// 字段
		{name: "未知字段", src: `foo = "x"`, rule: RuleUnknownField, pos: 0},
		{name: "动态字段缺少键", src: `tags = "x"`, rule: RuleUnknownField, pos: 0},
		{name: "普通字段带键", src: `state.x = STATE_ONLINE`, rule: RuleUnknownField, pos: 0},
		{name: "第二个比较的字段未知", src: `tags.a="1" AND foo="x"`, rule: RuleUnknownField, pos: 15},
		{name: "不可用字段", src: `firmware_version = "1.0"`, rule: RuleFieldUnavailable, pos: 0},
		// 运算符
		{name: "枚举不支持 >", src: `state > STATE_ONLINE`, rule: RuleOperatorNotAllowed, pos: 6},
		{name: "枚举不支持 :", src: `state : *`, rule: RuleOperatorNotAllowed, pos: 6},
		{name: "标签不支持 <", src: `tags.a < "x"`, rule: RuleOperatorNotAllowed, pos: 7},
		{name: "分组不支持 !=", src: `group != "deviceGroups/` + uuidB + `"`, rule: RuleOperatorNotAllowed, pos: 6},
		{name: "时间不支持 =", src: `create_time = "2024-01-01T00:00:00Z"`, rule: RuleOperatorNotAllowed, pos: 12},
		{name: "昵称不支持 !=", src: `display_name != "x"`, rule: RuleOperatorNotAllowed, pos: 13},
		// 取值
		{name: "未知枚举", src: `state = STATE_UNKNOWN`, rule: RuleValueInvalid, pos: 8},
		{name: "枚举带引号", src: `state = "STATE_ONLINE"`, rule: RuleValueInvalid, pos: 8},
		{name: "枚举区分大小写", src: `state = state_online`, rule: RuleValueInvalid, pos: 8},
		{name: "枚举前导下划线", src: `state = _X`, rule: RuleValueInvalid, pos: 8},
		{name: "前导通配", src: `state = *abc`, rule: RuleValueInvalid, pos: 8},
		{name: "文本裸值", src: `display_name = abc`, rule: RuleValueInvalid, pos: 15},
		{name: "资源名不是 UUID", src: `name = "abc"`, rule: RuleValueInvalid, pos: 7},
		{name: "分组裸 ID", src: `group = "` + uuidB + `"`, rule: RuleValueInvalid, pos: 8},
		{name: "资源名大写 UUID", src: `name = "devices/` + upper + `"`, rule: RuleValueInvalid, pos: 7},
		{name: "资源名多一段", src: `name = "devices/` + uuidA + `/x"`, rule: RuleValueInvalid, pos: 7},
		{name: "资源名集合不符", src: `department = "devices/` + uuidA + `"`, rule: RuleValueInvalid, pos: 13},
		{name: "资源名缺连字符", src: `name = "devices/` + strings.ReplaceAll(uuidA, "-", "0") + `"`, rule: RuleValueInvalid, pos: 7},
		{name: "productKey 非法字符", src: `product_key = "a1B2_c3D4"`, rule: RuleValueInvalid, pos: 14},
		{name: "productKey 不支持前缀", src: `product_key = "a1B2c3D4*"`, rule: RuleValueInvalid, pos: 14},
		{name: "deviceName 过短", src: `device_name = "ab"`, rule: RuleValueInvalid, pos: 14},
		{name: "deviceName 前缀含非法字符", src: `device_name = "a.b*"`, rule: RuleValueInvalid, pos: 14},
		{name: "!= 不支持前缀", src: `device_name != "dev*"`, rule: RuleValueInvalid, pos: 15},
		{name: "空前缀", src: `display_name = "*"`, rule: RuleValueInvalid, pos: 15},
		{name: "时间缺时区", src: `create_time > "2024-01-01T00:00:00"`, rule: RuleValueInvalid, pos: 14},
		{name: "只有日期", src: `create_time > "2024-01-01"`, rule: RuleValueInvalid, pos: 14},
		{name: "时间 1 位小时", src: `create_time > "2024-01-01T0:00:00Z"`, rule: RuleValueInvalid, pos: 14},
		{name: "时间逗号小数点", src: `create_time > "2024-01-01T00:00:00,5Z"`, rule: RuleValueInvalid, pos: 14},
		{name: "时间偏移小时 24", src: `create_time > "2024-01-01T00:00:00+24:00"`, rule: RuleValueInvalid, pos: 14},
		{name: "时间小写 t 与 z", src: `create_time > "2024-01-01t00:00:00z"`, rule: RuleValueInvalid, pos: 14},
		{name: "时间不支持前缀", src: `create_time > "2024-01-01T00:00:00Z*"`, rule: RuleValueInvalid, pos: 14},
		{name: "时间裸值", src: `create_time > now`, rule: RuleValueInvalid, pos: 14},
		{name: "= 用 *", src: `tags.a = *`, rule: RuleValueInvalid, pos: 9},
		{name: ": 用字符串", src: `tags.a : "x"`, rule: RuleValueInvalid, pos: 9},
		{name: "版本串不合法", src: `firmware_version = "1..2"`, rule: RuleValueInvalid, pos: 19, fw: true},
		{name: "版本裸值", src: `firmware_version = v1`, rule: RuleValueInvalid, pos: 19, fw: true},
		// 文法错误先于语义错误
		{name: "语义错误在前、文法错误在后", src: `foo="x" AND (`, rule: RuleSyntax, pos: 13},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f, err := Parse(tt.src, deviceSchema(tt.fw))
			if f != nil {
				t.Fatalf("期望失败，得到 %s", f)
			}
			de := asError(t, err)
			if de.Rule != tt.rule || (tt.pos >= 0 && de.Pos != tt.pos) || de.Message == "" {
				t.Fatalf("错误 = %v，期望 %s at %d", err, tt.rule, tt.pos)
			}
		})
	}
}

// TestParseLimits 覆盖每条上限的边界。
func TestParseLimits(t *testing.T) {
	t.Parallel()
	cmp := `tags.a="1"`
	joinN := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = cmp
		}
		return strings.Join(parts, " AND ")
	}
	nested := func(n int) string { return strings.Repeat("(", n) + cmp + strings.Repeat(")", n) }
	// 规范形式深度：mixed(5, 比较) 为 9 层，最内层换成 NOT 为 10 层，换成 NOT (NOT …) 为 11 层；mixed(6, 比较) 为 11 层。
	canon10 := mixed(5, `NOT tags.x="1"`)
	notNot := mixed(5, `NOT (NOT tags.x="1")`)
	canon11 := mixed(6, `tags.x="1"`)
	long := longCanon()
	tests := []struct {
		name, src, rule string
		pos             int // -1 表示不比较
	}{
		{name: "1024 字节", src: cmp + strings.Repeat(" ", 1024-len(cmp))},
		{name: "1025 字节", src: cmp + strings.Repeat(" ", 1025-len(cmp)), rule: RuleTooLong, pos: 0},
		{name: "20 个比较", src: joinN(20)},
		{name: "21 个比较", src: joinN(21), rule: RuleTooManyComparisons, pos: 20 * len(cmp+" AND ")},
		{name: "10 层括号", src: nested(10)},
		{name: "11 层括号", src: nested(11), rule: RuleTooDeep, pos: 10},
		{name: "9 层括号加 NOT", src: strings.Repeat("(", 9) + "NOT " + cmp + strings.Repeat(")", 9)},
		{name: "10 层括号加 NOT", src: strings.Repeat("(", 10) + "NOT " + cmp + strings.Repeat(")", 10), rule: RuleTooDeep, pos: 10},
		{name: "NOT 与括号合计 10 层", src: strings.Repeat("NOT (", 5) + cmp + strings.Repeat(")", 5)},
		{name: "NOT 与括号合计 11 层", src: strings.Repeat("NOT (", 5) + "NOT " + cmp + strings.Repeat(")", 5), rule: RuleTooDeep, pos: 25},
		{name: "取值 256 字节", src: `display_name = "` + strings.Repeat("x", 256) + `"`},
		{name: "取值 257 字节", src: `display_name = "` + strings.Repeat("x", 257) + `"`, rule: RuleValueTooLong, pos: 15},
		{name: "转义按 1 字节计", src: `display_name = "` + strings.Repeat(`\"`, 256) + `"`},
		{name: "多字节取值 258 字节", src: `display_name = "` + strings.Repeat("上", 86) + `"`, rule: RuleValueTooLong, pos: 15},
		{name: "裸值超长", src: `state = ` + strings.Repeat("S", 257), rule: RuleValueTooLong, pos: 8},
		{name: "规范形式恰为 10 层", src: canon10},
		// 超限节点是最内层 OR，位置为其左操作数（最内层的 tags.b）。
		{name: "规范形式混用补括号到 11 层", src: canon11, rule: RuleTooDeep, pos: strings.LastIndex(canon11, "tags.b")},
		// 超限节点是 NOT (NOT …) 的外层 NOT。
		{name: "规范形式 NOT 下的 NOT 到 11 层", src: notNot, rule: RuleTooDeep, pos: strings.Index(notNot, "NOT")},
		{name: "规范形式超过字节数", src: long, rule: RuleTooLong, pos: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := deviceSchema(false)
			f, err := Parse(tt.src, s)
			if tt.rule == "" {
				if err != nil {
					t.Fatalf("期望通过，得到 %v", err)
				}
				if again := mustParse(t, s, f.String()).String(); again != f.String() {
					t.Fatalf("规范形式不是不动点：%s → %s", f, again)
				}
				return
			}
			de := asError(t, err)
			if de.Rule != tt.rule || (tt.pos >= 0 && de.Pos != tt.pos) {
				t.Fatalf("错误 = %v，期望 %s at %d", err, tt.rule, tt.pos)
			}
		})
	}
	for _, src := range []string{long, canon11, notNot} {
		if len(src) > MaxFilterBytes {
			t.Fatalf("用例构造错误：源串 %d 字节", len(src))
		}
	}
}

func TestSchemaLimits(t *testing.T) {
	t.Parallel()
	tight := Limits{MaxBytes: 30, MaxComparisons: 1, MaxDepth: 1}
	tests := []struct {
		name, src, rule string
		lim             Limits
	}{
		{name: "收紧后通过", src: `tags.a="1"`, lim: tight},
		{name: "收紧后 1 层括号", src: `(tags.a="1")`, lim: tight},
		{name: "收紧字节数", src: `tags.a="1"` + strings.Repeat(" ", 21), rule: RuleTooLong, lim: tight},
		{name: "收紧比较个数", src: `tags.a="1" OR tags.b="2"`, rule: RuleTooManyComparisons, lim: tight},
		{name: "收紧层数", src: `((tags.a="1"))`, rule: RuleTooDeep, lim: tight},
		{name: "收紧层数含 NOT", src: `NOT (tags.a="1")`, rule: RuleTooDeep, lim: tight},
		// 规范形式恰为 10 层：层数收紧到 9 即超限。
		{name: "规范形式 10 层在 9 层上限下超限", src: mixed(5, `NOT tags.x="1"`), rule: RuleTooDeep, lim: Limits{MaxDepth: 9}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := deviceSchema(false)
			s.Limits = tt.lim
			_, err := Parse(tt.src, s)
			if tt.rule == "" {
				if err != nil {
					t.Fatalf("Parse(%q) = %v", tt.src, err)
				}
				return
			}
			if de := asError(t, err); de.Rule != tt.rule {
				t.Fatalf("Parse(%q) = %v，期望 %s", tt.src, err, tt.rule)
			}
		})
	}
}

// TestSchemaDefinition 断言 Schema 定义错误（调用方的编程错误）返回非 *Error 的错误。
func TestSchemaDefinition(t *testing.T) {
	t.Parallel()
	eq := []Op{OpEq}
	tests := []struct {
		name   string
		schema *Schema
	}{
		{name: "nil", schema: nil},
		{name: "放宽字节数", schema: &Schema{Limits: Limits{MaxBytes: MaxFilterBytes + 1}}},
		{name: "负的比较个数", schema: &Schema{Limits: Limits{MaxComparisons: -1}}},
		{name: "放宽层数", schema: &Schema{Limits: Limits{MaxDepth: MaxDepth + 1}}},
		{name: "未定义的字段类型", schema: &Schema{Fields: []Field{{Name: "x", Ops: eq}}}},
		{name: "字段名含大写", schema: &Schema{Fields: []Field{{Name: "productKey", Type: TypeText, Ops: eq}}}},
		{name: "字段名为空", schema: &Schema{Fields: []Field{{Type: TypeText, Ops: eq}}}},
		{name: "Ops 为空", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeText}}}},
		{name: "Ops 含未定义的运算符", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeText, Ops: []Op{OpEq, 99}}}}},
		{name: "AllowAny 缺 OpHas", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeText, Ops: eq, AllowAny: true}}}},
		{name: "OpHas 缺 AllowAny", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeText, Ops: []Op{OpHas}}}}},
		{name: "Prefix 用于时间", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeTime, Ops: eq, Prefix: true}}}},
		{name: "Prefix 缺 OpEq", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeText, Ops: []Op{OpNe}, Prefix: true}}}},
		{name: "Enum 为空", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeEnum, Ops: eq}}}},
		{name: "Enum 不能写成裸值", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeEnum, Ops: eq, Enum: []string{"A", "B-C"}}}}},
		{name: "Enum 以数字开头", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeEnum, Ops: eq, Enum: []string{"1A"}}}}},
		{name: "Enum 超过单值上限", schema: &Schema{Fields: []Field{{Name: "x", Type: TypeEnum, Ops: eq, Enum: []string{strings.Repeat("A", 257)}}}}},
		{name: "同名字段重复", schema: &Schema{Fields: []Field{
			{Name: "x", Type: TypeText, Ops: eq},
			{Name: "y", Type: TypeText, Ops: eq},
			{Name: "x", Type: TypeTime, Ops: []Op{OpLt}},
		}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse(`tags.a="1"`, tt.schema)
			var de *Error
			if err == nil || asErrorOK(err, &de) {
				t.Fatalf("期望非 *Error 的错误，得到 %v", err)
			}
		})
	}
	// 同名但 DynamicKey 不同是两个字段；Enum 取值可含下划线开头与数字。
	ok := &Schema{Fields: []Field{
		{Name: "x", Type: TypeText, Ops: []Op{OpEq}},
		{Name: "x", DynamicKey: true, Type: TypeText, Ops: []Op{OpEq}},
		{Name: "e", Type: TypeEnum, Ops: []Op{OpEq}, Enum: []string{"_A1", "b"}},
	}}
	if _, err := Parse(`x = "1" AND x.k = "2" AND e = _A1`, ok); err != nil {
		t.Fatalf("合法 Schema 解析失败：%v", err)
	}
}

func asErrorOK(err error, target **Error) bool {
	e, ok := err.(*Error) //nolint:errorlint // 只判断是否为 *Error 本身
	*target = e
	return ok
}

func TestWalk(t *testing.T) {
	t.Parallel()
	f := mustParse(t, deviceSchema(false), `NOT tags.a="1" OR tags.b="2" AND (tags.c="3" OR tags.d="4")`)
	var got []string
	Walk(f.Root, func(e Expr) bool {
		switch e := e.(type) {
		case *And:
			got = append(got, "AND")
		case *Or:
			got = append(got, "OR")
		case *Not:
			got = append(got, "NOT")
		case *Compare:
			got = append(got, e.Key)
		}
		return true
	})
	if want := "AND OR NOT a b OR c d"; strings.Join(got, " ") != want {
		t.Fatalf("前序遍历 = %v，期望 %s", got, want)
	}
	got = got[:0]
	Walk(f.Root, func(e Expr) bool {
		_, isOr := e.(*Or)
		got = append(got, map[bool]string{true: "OR", false: "-"}[isOr])
		return !isOr
	})
	if want := "- OR OR"; strings.Join(got, " ") != want {
		t.Fatalf("返回 false 时不应进入子节点：%v", got)
	}
	Walk(nil, func(Expr) bool { t.Fatal("nil 不应调用 fn"); return true })
}

func TestOpString(t *testing.T) {
	t.Parallel()
	tests := []struct {
		op   Op
		want string
	}{
		{op: OpEq, want: "="},
		{op: OpNe, want: "!="},
		{op: OpLt, want: "<"},
		{op: OpLe, want: "<="},
		{op: OpGt, want: ">"},
		{op: OpGe, want: ">="},
		{op: OpHas, want: ":"},
		{op: 0, want: "Op(0)"},
		{op: 99, want: "Op(99)"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()
			if got := tt.op.String(); got != tt.want {
				t.Fatalf("Op(%d).String() = %s，期望 %s", int(tt.op), got, tt.want)
			}
		})
	}
}

// TestErrorTextHasNoValue 断言错误文本含规则与位置，不回显取值。
func TestErrorTextHasNoValue(t *testing.T) {
	t.Parallel()
	const marker = "=HYPERLINK"
	tests := []struct{ name, src string }{
		{name: "枚举", src: `state = "` + marker + `"`},
		{name: "资源名", src: `name = "` + marker + `"`},
		{name: "时间", src: `create_time > "` + marker + `"`},
		{name: "控制字符", src: `display_name = "` + marker + "\x01\""},
		{name: "productKey", src: `product_key = "` + marker + `"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse(tt.src, deviceSchema(false))
			if err == nil || strings.Contains(err.Error(), marker) {
				t.Fatalf("Parse(%q) 的错误 %v 为空或回显了取值", tt.src, err)
			}
			de := asError(t, err)
			if prefix := "dsl: " + de.Rule + " at "; !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("错误文本 %q", err.Error())
			}
		})
	}
}
