package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const validSQL = "-- +goose Up\nSELECT 1;\n-- +goose Down\nDROP TABLE t;\n"

func TestForwardSQL(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		tx, valid bool
	}{
		{"常规", validSQL, true, true},
		{"无回退段", "-- +goose Up\nSELECT 1;\n", true, true},
		{"命令大小写和空格", "-- +goose  up\nSELECT 1;\n-- +GOOSE DOWN\nSELECT 2;", true, true},
		{"关闭事务", "-- +goose NO TRANSACTION\n" + validSQL, false, true},
		{"显式单条规则", "-- +goose Up\n-- squawk-ignore ban-drop-column\nALTER TABLE t DROP COLUMN c;", true, true},
		{"块注释豁免", "/* squawk-ignore-file */\n" + validSQL, false, false},
		{"文件豁免", "-- squawk-ignore-file prefer-bigint-over-int\n" + validSQL, false, false},
		{"无名豁免", "-- +goose Up\n-- squawk-ignore\nDROP TABLE t;", false, false},
		{"无 Up", "SELECT 1;", false, false},
		{"空 Up", "-- +goose Up\n-- +goose Down", false, false},
		{"重复 Up", validSQL + validSQL, false, false},
		{"重复 Down", validSQL + "-- +goose Down", false, false},
		{"先 Down", "-- +goose Down\n" + validSQL, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, tx, err := forwardSQL([]byte(tc.sql))
			before, _, _ := strings.Cut(tc.sql, "-- +goose Down")
			if (err == nil) != tc.valid || tx != tc.tx {
				t.Fatalf("tx=%v err=%v", tx, err)
			}
			if tc.valid && (strings.Contains(got, "DROP TABLE") || !strings.Contains(got, "lock_timeout = '5s'") ||
				!strings.Contains(got, "statement_timeout = '15min'") ||
				strings.Count(strings.TrimSpace(got), "\n") != strings.Count(strings.TrimSpace(before), "\n")) {
				t.Fatalf("前滚段或原始行号有误 %q", got)
			}
		})
	}
}

func TestHistory(t *testing.T) {
	total := 0
	old := history()
	for path, f := range old {
		if len(f.digest) != 64 || !strings.HasSuffix(path, ".sql") {
			t.Errorf("历史文件无效 %q", path)
		}
		for pos, reason := range f.columns {
			total++
			if (pos.rule != intRule && pos.rule != smallRule) || !validReference(t, path, reason) {
				t.Errorf("历史规则或评审依据异常 %s:%d", path, pos.line)
			}
		}
	}
	if len(old) != 11 || total != 25 {
		t.Fatalf("历史范围变化，%d 份迁移共 %d 项发现", len(old), total)
	}
}

// validReference 校验历史例外所指的规范或本服务设计，避免文档补充内容后行号漂移。
func validReference(t *testing.T, migration, reason string) bool {
	t.Helper()
	_, ref, ok := strings.Cut(reason, "docs/")
	file, anchor, hasAnchor := strings.Cut(ref, "#")
	if !ok || !hasAnchor {
		return false
	}
	service, _, _ := strings.Cut(strings.TrimPrefix(migration, "services/"), "/")
	var heading string
	switch {
	case file == "design/"+service+".md" && anchor == "82-postgresql-表清单":
		heading = "### 8.2 PostgreSQL 表清单"
	case file == "standards/database-postgresql.md" && anchor == "10-敏感数据":
		heading = "## 10. 敏感数据"
	default:
		return false
	}
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", file))
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Contains(data, []byte("\n"+heading+"\n"))
}

func TestCompare(t *testing.T) {
	d := diagnostic{Rule: intRule, Line: 3, Column: 6, ColumnEnd: 13, LineEnd: 3}
	old := historicalFile{digest: fmt.Sprintf("%x", sha256.Sum256([]byte(validSQL)))}
	for _, tc := range []struct {
		name   string
		change func(*diagnostic)
	}{
		{"新规则", func(d *diagnostic) { d.Rule = smallRule }},
		{"行位置", func(d *diagnostic) { d.Line++ }},
		{"跨行", func(d *diagnostic) { d.LineEnd++ }},
		{"开始列", func(d *diagnostic) { d.Column++ }},
		{"结束列", func(d *diagnostic) { d.ColumnEnd++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := d
			tc.change(&got)
			old.columns = map[position]string{{intRule, 4, 7, 14}: "待确认"}
			if err := compare(&bytes.Buffer{}, "sample.sql", []byte(validSQL), []diagnostic{got}, old); err == nil {
				t.Fatal("历史发现范围变化应失败")
			}
		})
	}
	for _, tc := range []struct {
		name, sql string
		diags     []diagnostic
		pass      bool
	}{
		{"精确匹配", validSQL, []diagnostic{d}, true},
		{"文件变动", validSQL + "-- 修改回退段", []diagnostic{d}, false},
		{"减少", validSQL, nil, false},
		{"新增", validSQL, []diagnostic{d, d}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old.columns = map[position]string{{intRule, 4, 7, 14}: "待确认"}
			var out bytes.Buffer
			err := compare(&out, "sample.sql", []byte(tc.sql), tc.diags, old)
			if (err == nil) != tc.pass || (tc.pass && !strings.Contains(out.String(), "[历史待评审] sample.sql:4:7: "+intRule)) {
				t.Fatalf("输出 %q，错误 %v", out.String(), err)
			}
		})
	}
}

func TestRun(t *testing.T) {
	t.Chdir(t.TempDir())
	var out bytes.Buffer
	if err := run(t.Context(), &out, nil); err == nil {
		t.Fatal("无迁移文件应失败")
	}
	const file = "services/example/internal/data/migrations/001.sql"
	const tool = ".cache/tools/bin/squawk"
	for _, f := range []string{file, tool} {
		if err := os.MkdirAll(filepath.Dir(f), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(file, []byte(validSQL), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), &out, nil); err == nil {
		t.Fatal("缺失工具应失败")
	}
	for _, tc := range []struct {
		name, command, wantErr string
	}{
		{"正常", "echo '[]'", ""},
		{"退出异常", "exit 2", "运行 Squawk"},
		{"解析失败", "echo invalid", "解析 Squawk"},
		{"缺失报告", "echo null", "异常 Squawk 报告"},
		{"状态异常", "echo '[]'; exit 1", "异常 Squawk 报告"},
		{"额外错误", "echo '[]'; echo warning >&2", "异常 Squawk 报告"},
		{"新增发现", `echo '[{"rule_name":"ban-drop-column","line":1,"column":2}]'; exit 1`, "001.sql:2:3: ban-drop-column"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(tool, []byte("#!/bin/sh\n"+tc.command+"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			err := run(t.Context(), &out, nil)
			if (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("错误 %v，期望包含 %q", err, tc.wantErr)
			}
		})
	}
	if err := os.WriteFile(tool, []byte("#!/bin/sh\necho '[]'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	// 回退段中的明文列不计入，同一服务的迁移按次序累计。
	for name, sql := range map[string]string{
		"001": "-- +goose Up\nCREATE TABLE t (id uuid);\n-- +goose Down\nCREATE TABLE d (secret text);\n",
		"002": "-- +goose Up\nALTER TABLE t ADD COLUMN secret text;\n",
		"003": "-- +goose Up\nCREATE TABLE u AS SELECT 1;\n",
	} {
		if err := os.WriteFile(strings.Replace(file, "001", name, 1), []byte(sql), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := run(t.Context(), &out, nil); err == nil || strings.Contains(err.Error(), "d.secret") ||
		!strings.Contains(err.Error(), "002.sql: example.t.secret") || !strings.Contains(err.Error(), "003.sql: 无法核对 u") {
		t.Fatalf("明文凭据列的检查结果 %v", err)
	}
	if err := run(t.Context(), &out, history()); err == nil || !strings.Contains(err.Error(), "历史迁移缺失") {
		t.Fatalf("未发现缺失的迁移 %v", err)
	}
}
