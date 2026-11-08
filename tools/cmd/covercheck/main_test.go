package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const prefix = "github.com/dengxinlin/iot-platform/"

func writeProfile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// fixture 构造两个服务：device 的 biz 覆盖率 90%，iam 的 biz 覆盖率 30%，合并后为 60%。
func fixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	writeProfile(t, dir, "pkg.out", "mode: atomic\n"+
		prefix+"pkg/a/a.go:1.1,2.2 8 1\n"+
		prefix+"pkg/a/a.go:3.1,4.2 2 0\n"+
		prefix+"pkg/a/a.pb.go:1.1,2.2 100 0\n"+ // 生成代码不计入
		"malformed line\n"+
		prefix+"pkg/a/a.go:5.1,6.2 x 1\n") // 数字非法，忽略
	writeProfile(t, dir, "dup.out", "mode: atomic\n"+
		prefix+"pkg/a/a.go:3.1,4.2 2 5\n") // 同一语句块在另一份文件中被覆盖
	writeProfile(t, dir, "services_device.out", "mode: atomic\n"+
		prefix+"services/device/internal/biz/b.go:1.1,2.2 9 1\n"+
		prefix+"services/device/internal/biz/sub/c.go:1.1,2.2 1 0\n"+
		prefix+"services/device/internal/data/d.go:1.1,2.2 50 0\n")
	writeProfile(t, dir, "services_iam.out", "mode: atomic\n"+
		prefix+"services/iam/internal/biz/b.go:1.1,2.2 3 1\n"+
		prefix+"services/iam/internal/biz/b.go:3.1,4.2 7 0\n"+
		prefix+"services/iam/internal/biz/mock_repo.go:1.1,2.2 40 0\n") // mock 不计入
	return dir
}

func TestReportRules(t *testing.T) {
	blocks, err := loadProfiles(fixture(t))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		rules    []threshold
		wantPass bool
		wantOut  []string
	}{
		{
			name:     "pkg 合并后 100%",
			rules:    []threshold{{pattern: "pkg/", min: 80}},
			wantPass: true,
			wantOut:  []string{"✓ pkg/", "语句 10/10"},
		},
		{
			name:     "biz 合并统计 60% 不达标",
			rules:    []threshold{{pattern: "/internal/biz/", min: 70}},
			wantPass: false,
			wantOut:  []string{"✗ /internal/biz/", "语句 12/20"},
		},
		{
			name:     "biz 合并统计 60% 达到 50%",
			rules:    []threshold{{pattern: "/internal/biz/", min: 50}},
			wantPass: true,
		},
		{
			name:     "按服务分组：iam 不达标",
			rules:    []threshold{{pattern: "services/*/internal/biz/", min: 70}},
			wantPass: false,
			wantOut: []string{
				"✓ services/device/internal/biz/", "语句 9/10",
				"✗ services/iam/internal/biz/", "语句 3/10",
			},
		},
		{
			name:     "按服务分组：都达到 30%",
			rules:    []threshold{{pattern: "services/*/internal/biz/", min: 30}},
			wantPass: true,
		},
		{
			name:     "无可统计代码时跳过",
			rules:    []threshold{{pattern: "protocol/", min: 80}, {pattern: "apps/*/internal/biz/", min: 70}},
			wantPass: true,
			wantOut:  []string{"- apps/*/internal/biz/", "- protocol/", "无可统计代码，跳过"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			if got := report(&out, blocks, tt.rules, prefix); got != tt.wantPass {
				t.Errorf("report() = %v，期望 %v；输出：\n%s", got, tt.wantPass, out.String())
			}
			for _, want := range tt.wantOut {
				if !strings.Contains(out.String(), want) {
					t.Errorf("输出缺少 %q：\n%s", want, out.String())
				}
			}
		})
	}
}

func TestReportLineZeroStatements(t *testing.T) {
	var out bytes.Buffer
	if !reportLine(&out, "x/", 80, &agg{}) {
		t.Error("没有语句的分组应视为达标")
	}
	if !strings.Contains(out.String(), "无可统计语句") {
		t.Errorf("输出异常：%s", out.String())
	}
}

func TestMatch(t *testing.T) {
	tests := []struct {
		rel, pattern string
		wantGroup    string
		wantOK       bool
	}{
		{"services/x/internal/biz/a.go", "/internal/biz/", "/internal/biz/", true},
		{"pkg/a.go", "protocol/", "protocol/", false},
		{"pkg/log/a.go", "pkg/", "pkg/", true},
		{"services/x/internal/biz/a.go", "services/*/internal/biz/", "services/x/internal/biz/", true},
		{"services/x/internal/biz/sub/a.go", "services/*/internal/biz/", "services/x/internal/biz/", true},
		{"services/x/internal/data/a.go", "services/*/internal/biz/", "", false},
		{"services/x/internal/biz", "services/*/internal/biz/", "", false},
		{"services//internal/biz/a.go", "services/*/internal/biz/", "", false},
		{"apps/x/internal/biz/a.go", "services/*/internal/biz/", "", false},
		{"services/x/a.go", "services/*/internal/biz/", "", false},
		{"services/device/a.go", "services/*", "services/device", true},
		{"services/device/internal/bizutil/a.go", "services/*/internal/biz", "services/device/internal/bizutil", true},
		{"services/device/internal/data/a.go", "services/*/internal/biz", "", false},
		{"services/device", "services/*/internal/biz", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.rel+"|"+tt.pattern, func(t *testing.T) {
			group, ok := match(tt.rel, tt.pattern)
			if ok != tt.wantOK || group != tt.wantGroup {
				t.Errorf("match(%q, %q) = (%q, %v)，期望 (%q, %v)", tt.rel, tt.pattern, group, ok, tt.wantGroup, tt.wantOK)
			}
		})
	}
}

func TestParseRules(t *testing.T) {
	ths, err := parseRules([]string{"pkg/=80", "/internal/biz/=70.5", "services/*/internal/biz/=70"})
	if err != nil || len(ths) != 3 || ths[1].min != 70.5 {
		t.Fatalf("解析规则失败：%v %v", ths, err)
	}
	for _, bad := range []string{"no-equal", "=80", "pkg/=abc", "pkg/=101", "pkg/=-1", "/a/*/b/=70"} {
		if _, err := parseRules([]string{bad}); err == nil {
			t.Errorf("%q 应报错", bad)
		}
	}
	var r ruleList
	if err := r.Set("a=1"); err != nil || r.String() != "a=1" {
		t.Error("ruleList 行为异常")
	}
}

func TestLoadErrorsAndExclusions(t *testing.T) {
	if _, err := loadProfiles(t.TempDir()); err == nil {
		t.Error("没有覆盖率文件应报错")
	}
	if _, err := loadProfiles("["); err == nil {
		t.Error("非法 glob 应报错")
	}
	if err := loadProfile(filepath.Join(t.TempDir(), "missing.out"), map[string]block{}); err == nil {
		t.Error("文件不存在应报错")
	}
	dir := t.TempDir()
	writeProfile(t, dir, "long.out", strings.Repeat("x", 70*1024)) // 超过 Scanner 默认单行上限
	if _, err := loadProfiles(dir); err == nil {
		t.Error("超长行应报错")
	}
	for _, key := range []string{
		prefix + "pkg/x/mock_store.go:1.1,2.2",
		prefix + "api/gen/go/x.go:1.1,2.2",
		prefix + "services/x/internal/data/q.sql.go:1.1,2.2",
		prefix + "api/gen/go/x.pb.gw.go:1.1,2.2",
		prefix + "pkg/testutil/x.go:1.1,2.2",
	} {
		if !excluded(key) {
			t.Errorf("应排除 %s", key)
		}
	}
	if excluded(prefix + "pkg/x/store.go:1.1,2.2") {
		t.Error("普通代码不应排除")
	}
}

func TestRun(t *testing.T) {
	dir := fixture(t)
	tests := []struct {
		name     string
		args     []string
		wantCode int
		wantOut  string
		wantErr  string
	}{
		{
			name:     "全部通过",
			args:     []string{"-dir", dir, "-module-root", prefix, "-rule", "pkg/=80", "-rule", "services/*/internal/biz/=30"},
			wantCode: 0,
			wantOut:  "services/iam/internal/biz/",
		},
		{
			name:     "按服务不达标",
			args:     []string{"-dir", dir, "-module-root", strings.TrimSuffix(prefix, "/"), "-rule", "services/*/internal/biz/=70"},
			wantCode: 1,
			wantOut:  "✗ services/iam/internal/biz/",
		},
		{name: "规则非法", args: []string{"-dir", dir, "-rule", "bad"}, wantCode: 2, wantErr: "规则格式错误"},
		{name: "没有覆盖率文件", args: []string{"-dir", t.TempDir()}, wantCode: 2, wantErr: "未找到覆盖率文件"},
		{name: "未知参数", args: []string{"-unknown"}, wantCode: 2, wantErr: "flag provided but not defined"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tt.args, &stdout, &stderr); code != tt.wantCode {
				t.Errorf("退出码 %d，期望 %d；stdout：%s stderr：%s", code, tt.wantCode, stdout.String(), stderr.String())
			}
			if !strings.Contains(stdout.String(), tt.wantOut) {
				t.Errorf("stdout 缺少 %q：%s", tt.wantOut, stdout.String())
			}
			if !strings.Contains(stderr.String(), tt.wantErr) {
				t.Errorf("stderr 缺少 %q：%s", tt.wantErr, stderr.String())
			}
		})
	}
}
