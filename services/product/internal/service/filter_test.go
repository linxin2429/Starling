package service

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// testFields 是测试用的过滤字段白名单（与 ListProducts 的字段形态相同）。
var testFields = map[string]FilterField{
	"display_name": {Prefix: true},
	"state":        {},
	"category":     {},
	"create_time":  {Ordered: true},
}

func TestParseFilter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
		want []biz.FilterCondition
	}{
		{"empty", "", nil},
		{"blank", "   ", nil},
		{"single_eq", `state = STATE_PUBLISHED`, []biz.FilterCondition{
			{Field: "state", Op: biz.OpEq, Value: "STATE_PUBLISHED"},
		}},
		{"and_with_prefix", `display_name = "温湿*" AND create_time >= "2026-12-01T00:00:00Z"`, []biz.FilterCondition{
			{Field: "display_name", Op: biz.OpEq, Value: "温湿", Prefix: true},
			{Field: "create_time", Op: biz.OpGe, Value: "2026-12-01T00:00:00Z"},
		}},
		{
			// 空白连接与全部运算符
			"all_operators", `create_time<1 create_time<=2 create_time>3 create_time>=4 state!=x`,
			[]biz.FilterCondition{
				{Field: "create_time", Op: biz.OpLt, Value: "1"},
				{Field: "create_time", Op: biz.OpLe, Value: "2"},
				{Field: "create_time", Op: biz.OpGt, Value: "3"},
				{Field: "create_time", Op: biz.OpGe, Value: "4"},
				{Field: "state", Op: biz.OpNe, Value: "x"},
			},
		},
		{"escape", `display_name = "a\"b\\c"`, []biz.FilterCondition{
			{Field: "display_name", Op: biz.OpEq, Value: `a"b\c`},
		}},
		// 不认识的转义原样保留
		{"unknown_escape_kept", `display_name = "a\nb"`, []biz.FilterCondition{
			{Field: "display_name", Op: biz.OpEq, Value: `a\nb`},
		}},
		// 多字节字符不被当作空白切分
		{"multibyte_not_space", `state = Åà AND display_name = Åà*`, []biz.FilterCondition{
			{Field: "state", Op: biz.OpEq, Value: "Åà"},
			{Field: "display_name", Op: biz.OpEq, Value: "Åà", Prefix: true},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseFilter(tt.in, testFields)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseFilterErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
	}{
		{"unknown_field", `nope = 1`},
		{"missing_field", `= 1`},
		{"missing_operator", `state`},
		{"missing_value", `state =`},
		{"ordered_not_allowed", `state > 1`},
		{"or", `state = a OR state = b`},
		{"not", `NOT state = a`},
		{"parenthesis", `(state = a)`},
		{"minus", `-state = a`},
		{"unclosed_quote", `state = "abc`},
		{"wildcard_on_non_prefix_field", `state = "a*"`},
		{"wildcard_not_at_end", `display_name = "a*b*"`},
		{"wildcard_with_ne", `display_name != "a*"`},
		{"quoted_value_too_long", `state = "` + strings.Repeat("x", maxFilterValueLen+1) + `"`},
		{"bare_value_too_long", `state = ` + strings.Repeat("x", maxFilterValueLen+1)},
		{"too_many_conditions", strings.Repeat("state = a AND ", maxFilterConditions) + "state = a"},
		{"quote_after_bare_value", `state = a"b"`},
		{"trailing_paren", `state = a)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseFilter(tt.in, testFields)
			require.Error(t, err)
			e := errorx.From(err)
			assert.Equal(t, errorx.CodeInvalidArgument, e.Code())
			assert.Contains(t, e.Metadata(), "field.filter")
		})
	}
}

func TestParseOrderBy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
		want []biz.OrderField
	}{
		{"fields_and_directions", " create_time desc, display_name ASC ,state", []biz.OrderField{
			{Field: "create_time", Desc: true}, {Field: "display_name"}, {Field: "state"},
		}},
		{"blank", "  ", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseOrderBy(tt.in, "create_time", "display_name", "state")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseOrderByErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
	}{
		{"unknown_field", "nope"},
		{"invalid_direction", "create_time up"},
		{"extra_word", "create_time desc x"},
		{"empty_item", "create_time,,"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseOrderBy(tt.in, "create_time")
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		})
	}
}

// FuzzParseFilter：任意输入不 panic；成功时条件数、字段与值长度都在上限内，前缀条件只出现在允许前缀的字段上且值不含 *。
func FuzzParseFilter(f *testing.F) {
	for _, seed := range []string{
		``, `state = a`, `display_name = "温湿*"`, `create_time >= "2026-12-01T00:00:00Z" AND state != x`,
		`display_name = "a\"b\\c"`, `state = "`, `(`, `OR`, `a = b AND`, `create_time<1 create_time>2`,
		"state\t=\nx", `display_name="**"`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		conds, err := ParseFilter(in, testFields)
		if err != nil {
			if errorx.CodeOf(err) != errorx.CodeInvalidArgument {
				t.Fatalf("错误类别应为 INVALID_ARGUMENT: %v", err)
			}
			return
		}
		if len(conds) > maxFilterConditions {
			t.Fatalf("条件数 %d 超过上限", len(conds))
		}
		for _, c := range conds {
			spec, ok := testFields[c.Field]
			if !ok {
				t.Fatalf("返回了未登记的字段 %q", c.Field)
			}
			if len(c.Value) > maxFilterValueLen {
				t.Fatalf("值长度 %d 超过上限", len(c.Value))
			}
			if c.Op < biz.OpEq || c.Op > biz.OpGe {
				t.Fatalf("非法运算符 %d", c.Op)
			}
			if c.Op != biz.OpEq && c.Op != biz.OpNe && !spec.Ordered {
				t.Fatalf("字段 %s 不允许大小比较", c.Field)
			}
			if c.Prefix && (!spec.Prefix || c.Op != biz.OpEq || strings.Contains(c.Value, "*")) {
				t.Fatalf("非法的前缀条件 %+v", c)
			}
			if !c.Prefix && strings.HasSuffix(c.Value, "*") {
				t.Fatalf("末尾带 * 的值必须转为前缀条件 %+v", c)
			}
			if utf8.ValidString(in) && !utf8.ValidString(c.Value) {
				t.Fatalf("合法 UTF-8 的输入得到了非法的值 %q", c.Value)
			}
		}
	})
}
