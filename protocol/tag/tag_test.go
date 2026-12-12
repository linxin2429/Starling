package tag

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestValidateKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		k    string
		ok   bool
	}{
		{name: "小写", k: "region", ok: true},
		{name: "单个下划线", k: "_", ok: true},
		{name: "单个字母", k: "a", ok: true},
		{name: "大写、数字与下划线", k: "Region_2", ok: true},
		{name: "下划线开头", k: "_x9", ok: true},
		{name: "保留前缀由 IsReserved 判定", k: "sys_model", ok: true},
		{name: "64 字节", k: "a" + strings.Repeat("b", 63), ok: true},
		{name: "空串", k: ""},
		{name: "65 字节", k: "a" + strings.Repeat("b", 64)},
		{name: "数字开头", k: "9region"},
		{name: "连字符", k: "re-gion"},
		{name: "点", k: "re.gion"},
		{name: "空格", k: "re gion"},
		{name: "非 ASCII", k: "区域"},
		{name: "等号开头", k: "=cmd"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateKey(tt.k)
			if tt.ok != (err == nil) {
				t.Fatalf("ValidateKey(%q) = %v，期望通过 %v", tt.k, err, tt.ok)
			}
			if err != nil {
				assertRule(t, err, RuleInvalidKey, "")
			}
		})
	}
}

func TestIsReserved(t *testing.T) {
	t.Parallel()
	tests := []struct {
		k    string
		want bool
	}{
		{k: "sys_", want: true},
		{k: "sys_model", want: true},
		{k: "SYS_x", want: true},
		{k: "Sys_x", want: true},
		{k: "sYs_", want: true},
		{k: "sys"},
		{k: "sysx"},
		{k: "xsys_"},
		{k: "_sys_"},
		{k: ""},
	}
	for _, tt := range tests {
		t.Run("key="+tt.k, func(t *testing.T) {
			t.Parallel()
			if got := IsReserved(tt.k); got != tt.want {
				t.Fatalf("IsReserved(%q) = %v，期望 %v", tt.k, got, tt.want)
			}
		})
	}
}

func TestValidateValue(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		v    string
		ok   bool
	}{
		{name: "空串", v: "", ok: true},
		{name: "ASCII", v: "sh-01", ok: true},
		{name: "中文", v: "上海", ok: true},
		{name: "256 字节", v: strings.Repeat("v", 256), ok: true},
		{name: "多字节恰为 255 字节", v: strings.Repeat("上", 85), ok: true},
		{name: "以等号开头", v: "=1+1", ok: true},
		{name: "257 字节", v: strings.Repeat("v", 257)},
		{name: "多字节超过 256 字节", v: strings.Repeat("上", 86)},
		{name: "非法 UTF-8", v: "a\xffb"},
		{name: "换行", v: "a\nb"},
		{name: "制表符", v: "a\tb"},
		{name: "NUL", v: "a\x00b"},
		{name: "DEL", v: "a\x7fb"},
		{name: "C1 控制字符", v: "a\u0085b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateValue(tt.v)
			if tt.ok != (err == nil) {
				t.Fatalf("ValidateValue = %v，期望通过 %v", err, tt.ok)
			}
			if err != nil {
				assertRule(t, err, RuleInvalidValue, "")
			}
		})
	}
}

func TestValidateSet(t *testing.T) {
	t.Parallel()
	hundred := make(map[string]string, 100)
	for i := range 100 {
		hundred[fmt.Sprintf("k%02d", i)] = "v"
	}
	hundredOne := make(map[string]string, 101)
	for i := range 101 {
		hundredOne[fmt.Sprintf("k%03d", i)] = "v"
	}
	tests := []struct {
		name string
		tags map[string]string
		rule string // 空表示通过
		key  string
	}{
		{name: "nil", tags: nil},
		{name: "空", tags: map[string]string{}},
		{name: "保留前缀不在此检查", tags: map[string]string{"sys_x": "1"}},
		{name: "100 个", tags: hundred},
		{name: "合计恰为 4096 字节", tags: totalBytes(4096)},
		{name: "101 个", tags: hundredOne, rule: RuleTooMany},
		{name: "合计 4097 字节", tags: totalBytes(4097), rule: RuleTooLarge},
		{name: "键不合法", tags: map[string]string{"a": "1", "9b": "2"}, rule: RuleInvalidKey},
		{name: "值不合法时带键", tags: map[string]string{"a": "1", "region": "x\ny"}, rule: RuleInvalidValue, key: "region"},
		{name: "多处不合法时按键序取第一个", tags: map[string]string{"b": "\x01", "a": "\x02"}, rule: RuleInvalidValue, key: "a"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateSet(tt.tags)
			if tt.rule == "" {
				if err != nil {
					t.Fatalf("期望通过，得到 %v", err)
				}
				return
			}
			assertRule(t, err, tt.rule, tt.key)
		})
	}
}

// TestErrorTextHasNoInput 断言错误文本不回显输入值。
func TestErrorTextHasNoInput(t *testing.T) {
	t.Parallel()
	const marker = "=HYPERLINK"
	tests := []struct {
		name string
		err  error
	}{
		{name: "键", err: ValidateKey(marker)},
		{name: "值", err: ValidateValue(marker + "\n")},
		{name: "标签集", err: ValidateSet(map[string]string{"k": marker + "\n"})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.err == nil || strings.Contains(tt.err.Error(), marker) {
				t.Fatalf("错误 %v 为空或回显了输入", tt.err)
			}
		})
	}
}

// totalBytes 构造 100 个以内、键与值合计恰为 n 字节的合法标签。
func totalBytes(n int) map[string]string {
	tags := map[string]string{}
	for i := 0; n > 0; i++ {
		k := fmt.Sprintf("k%02d", i)
		v := min(n-len(k), MaxValueBytes)
		tags[k] = strings.Repeat("v", v)
		n -= len(k) + v
	}
	return tags
}

func assertRule(t *testing.T, err error, rule, key string) {
	t.Helper()
	var te *Error
	if !errors.As(err, &te) {
		t.Fatalf("期望 *Error，得到 %v", err)
	}
	if te.Rule != rule || te.Key != key || te.Message == "" {
		t.Fatalf("错误 = %+v，期望 rule=%s key=%q", te, rule, key)
	}
	if !strings.HasPrefix(err.Error(), "tag: "+rule+": ") {
		t.Fatalf("错误文本 %q", err.Error())
	}
}
