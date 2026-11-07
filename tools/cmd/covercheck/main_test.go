package main

import (
	"os"
	"path/filepath"
	"testing"
)

const prefix = "github.com/dengxinlin/iot-platform/"

func writeProfile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReport(t *testing.T) {
	dir := t.TempDir()
	writeProfile(t, dir, "pkg.out", "mode: atomic\n"+
		prefix+"pkg/a/a.go:1.1,2.2 8 1\n"+
		prefix+"pkg/a/a.go:3.1,4.2 2 0\n"+
		prefix+"pkg/a/a.pb.go:1.1,2.2 100 0\n"+ // 生成代码不计入
		prefix+"services/x/internal/biz/b.go:1.1,2.2 3 1\n"+
		prefix+"services/x/internal/biz/b.go:3.1,4.2 7 0\n"+
		"malformed line\n")
	writeProfile(t, dir, "dup.out", "mode: atomic\n"+
		prefix+"pkg/a/a.go:3.1,4.2 2 5\n") // 同一语句块在另一份文件中被覆盖

	blocks, err := loadProfiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	pkgRule := []threshold{{pattern: "pkg/", min: 80}}
	if !report(blocks, pkgRule, prefix) {
		t.Error("pkg 合并后覆盖率 100%，应通过")
	}
	bizRule := []threshold{{pattern: "/internal/biz/", min: 70}}
	if report(blocks, bizRule, prefix) {
		t.Error("biz 覆盖率 30%，应不通过")
	}
	if !report(blocks, []threshold{{pattern: "protocol/", min: 80}}, prefix) {
		t.Error("无可统计代码时应跳过")
	}
}

func TestParseRulesAndErrors(t *testing.T) {
	ths, err := parseRules([]string{"pkg/=80", "/internal/biz/=70.5"})
	if err != nil || len(ths) != 2 || ths[1].min != 70.5 {
		t.Fatalf("解析规则失败：%v %v", ths, err)
	}
	if _, err := parseRules([]string{"no-equal"}); err == nil {
		t.Error("缺少 = 应报错")
	}
	if _, err := parseRules([]string{"pkg/=abc"}); err == nil {
		t.Error("百分比非法应报错")
	}
	if _, err := loadProfiles(t.TempDir()); err == nil {
		t.Error("没有覆盖率文件应报错")
	}
	var r ruleList
	if err := r.Set("a=1"); err != nil || r.String() != "a=1" {
		t.Error("ruleList 行为异常")
	}
	if !excluded(prefix+"pkg/x/mock_store.go:1.1,2.2") || !excluded(prefix+"api/gen/go/x.go:1.1,2.2") {
		t.Error("应排除 mock 与 gen 代码")
	}
	if !matches("services/x/internal/biz/a.go", "/internal/biz/") || matches("pkg/a.go", "protocol/") {
		t.Error("路径匹配异常")
	}
}
