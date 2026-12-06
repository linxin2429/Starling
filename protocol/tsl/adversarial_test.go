package tsl

import (
	"errors"
	"runtime"
	"strings"
	"testing"
)

// maxIssueBytes 是单个问题的路径与消息长度之和的上限：路径各段不超过 64 字节，引用的不受信文本截断到 64 字节。
const maxIssueBytes = 1024

// repeatJoin 返回 n 个 s 以逗号连接的结果。
func repeatJoin(s string, n int) string {
	return strings.TrimSuffix(strings.Repeat(s+",", n), ",")
}

// assertBoundedIssues 断言 err 的问题数不超过 MaxIssues、单个问题有界，truncated 时最后一项为截断说明。
func assertBoundedIssues(t *testing.T, err error, truncated bool) {
	t.Helper()
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("期望 *ValidationError，得到 %v", err)
	}
	if len(ve.Issues) == 0 || len(ve.Issues) > MaxIssues {
		t.Fatalf("问题数 %d 超出 1～%d", len(ve.Issues), MaxIssues)
	}
	for _, is := range ve.Issues {
		if n := len(is.Path) + len(is.Message); n > maxIssueBytes {
			t.Fatalf("问题 %d 字节超过 %d：rule=%s path=%.100s…", n, maxIssueBytes, is.Rule, is.Path)
		}
	}
	last := ve.Issues[len(ve.Issues)-1]
	if got := len(ve.Issues) == MaxIssues && last.Rule == RuleLimitExceeded && last.Path == ""; got != truncated {
		t.Fatalf("截断标记 %v，期望 %v；最后一项 %v", got, truncated, last)
	}
}

// TestParseAdversarialIssues 覆盖恶意构造的文档：不合法的长标识符与大量子要素不会使问题列表随输入规模膨胀。
func TestParseAdversarialIssues(t *testing.T) {
	t.Parallel()
	longID := "_" + strings.Repeat("a", 100<<10)
	tests := []struct {
		name      string
		doc       string
		truncated bool
	}{
		{
			name: "long_property_id_many_fields",
			doc: docHead + `"properties":[{"identifier":"` + longID + `","name":"p","accessMode":"r",` +
				`"dataType":{"type":"struct","specs":{"fields":[` + repeatJoin(`{}`, 30000) + `]}}}]}`,
			truncated: true,
		},
		{
			name: "long_module_id_many_properties",
			doc: docHead + `"modules":[{"identifier":"` + longID + `","name":"m","properties":[` +
				repeatJoin(`{"identifier":"p","name":"p","accessMode":"r","dataType":{"type":"int"}}`, 1000) + `]}]}`,
			truncated: true,
		},
		{
			name: "duplicate_long_invalid_ids",
			doc: docHead + `"properties":[{"identifier":"s","name":"s","accessMode":"r",` +
				`"dataType":{"type":"struct","specs":{"fields":[` +
				repeatJoin(`{"identifier":"_`+strings.Repeat("b", 2000)+`"}`, 200) + `]}}}]}`,
			truncated: true,
		},
		{
			name: "long_invalid_id_single_issue",
			doc: docHead + `"properties":[{"identifier":"` + longID +
				`","name":"p","accessMode":"r","dataType":{"type":"int"}}]}`,
			truncated: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if len(tt.doc) > MaxDocumentBytes {
				t.Fatalf("文档 %d 字节超过上限", len(tt.doc))
			}
			for _, parse := range []func([]byte) (*Model, error){Parse, ParseCanonical} {
				_, err := parse([]byte(tt.doc))
				assertBoundedIssues(t, err, tt.truncated)
			}
		})
	}
}

// TestValidatePathUsesIndexForInvalidIdentifier 覆盖不合法标识符的路径：以下标代替标识符，完整标识符不再重复报告。
func TestValidatePathUsesIndexForInvalidIdentifier(t *testing.T) {
	t.Parallel()
	longID := strings.Repeat("m", MaxIdentifierLen+1)
	m := &Model{Modules: []Module{{
		Identifier: longID, Name: "m",
		Properties: []Property{prop("_x", scalar(TypeInt)), prop("ok", scalar(TypeInt))},
	}}}
	err := m.Validate()
	assertRule(t, err, RuleInvalidIdentifier, "modules[0]")
	assertRule(t, err, RuleInvalidIdentifier, "modules[0].properties[0]")
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatal(err)
	}
	for _, is := range ve.Issues {
		if is.Rule == RuleIdentifierTooLong {
			t.Fatalf("模块标识符不合法时不应再报告完整标识符：%v", is)
		}
	}
}

// TestParseTreeCostIndependentOfKeyLength 覆盖长键名下的大数组：语法树构建的分配量与键名长度无关，
// 问题中的键名被截断。不并行执行，以免其他测试的分配计入。
func TestParseTreeCostIndependentOfKeyLength(t *testing.T) {
	key := strings.Repeat("k", 250<<10)
	doc := docHead + `"` + key + `":[` + repeatJoin("0", 128<<10) + `]}`
	if len(doc) > MaxDocumentBytes {
		t.Fatalf("文档 %d 字节超过上限", len(doc))
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := Parse([]byte(doc))
	runtime.ReadMemStats(&after)
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 64<<20 {
		t.Fatalf("解析分配 %d 字节，超过 64 MiB", alloc)
	}
	assertBoundedIssues(t, err, false)
	assertRule(t, err, RuleUnknownField, clip(key))

	// 语法树阶段的问题（重复键）路径同样截断键名。
	dup := docHead + `"` + key + `":[{"a":1,"a":2}]}`
	_, err = ParseCanonical([]byte(dup))
	assertRule(t, err, RuleDuplicateKey, clip(key)+"[0].a")
	assertBoundedIssues(t, err, false)
}

func TestClip(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"short", "abc", "abc"},
		{"exact", strings.Repeat("a", maxQuotedBytes), strings.Repeat("a", maxQuotedBytes)},
		{"ascii_over", strings.Repeat("a", maxQuotedBytes+1), strings.Repeat("a", maxQuotedBytes) + "…"},
		// 63 个 ASCII 后接一个三字节字符：截断点落在字符中间时退回到字符开头。
		{"rune_boundary", strings.Repeat("a", maxQuotedBytes-1) + "描述", strings.Repeat("a", maxQuotedBytes-1) + "…"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := clip(tt.in); got != tt.want {
				t.Fatalf("clip = %q，期望 %q", got, tt.want)
			}
		})
	}
}
