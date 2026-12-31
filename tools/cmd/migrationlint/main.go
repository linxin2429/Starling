// Command migrationlint 按 PostgreSQL 17 和 goose 的前滚方式执行 Squawk（PG-48 至 PG-57），
// 并核对敏感字段的命名与类型（SEC-04）。
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
)

// Squawk JSON 中行、列从零开始，结束列不含在内。
type diagnostic struct {
	Rule      string `json:"rule_name"`
	Line      int    `json:"line"`
	Column    int    `json:"column"`
	LineEnd   int    `json:"line_end"`
	ColumnEnd int    `json:"column_end"`
	Message   string `json:"message"`
}

func main() {
	if err := run(context.Background(), os.Stdout, history()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run 对每份文件和每条历史发现做双向比对。即使有新增问题也输出其余文件的报告。
func run(ctx context.Context, out io.Writer, pending map[string]historicalFile) error {
	root, err := os.OpenRoot(".")
	if err != nil {
		return err
	}
	defer root.Close()
	files, err := fs.Glob(root.FS(), "services/*/internal/data/migrations/*.sql")
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return errors.New("未找到服务 SQL 迁移")
	}
	var failures []error
	schemas := map[string]schema{}
	reported := 0
	for _, path := range files {
		sql, err := root.ReadFile(path)
		if err != nil {
			return err
		}
		old := pending[path]
		delete(pending, path)
		up, tx, err := forwardSQL(sql)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", path, err))
			continue
		}
		service := strings.Split(path, "/")[1]
		if schemas[service] == nil {
			schemas[service] = schema{}
		}
		if err := schemas[service].apply(path, up); err != nil {
			failures = append(failures, err)
		}
		diags, err := squawk(ctx, up, tx)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", path, err))
			continue
		}
		reported += len(diags)
		if err := compare(out, path, sql, diags, old); err != nil {
			failures = append(failures, err)
		}
	}
	for _, service := range slices.Sorted(maps.Keys(schemas)) {
		failures = append(failures, schemas[service].check(service)...)
	}
	for path := range pending {
		failures = append(failures, fmt.Errorf("%s: 历史迁移缺失（PG-52）", path))
	}
	fmt.Fprintf(out, "Squawk: %d 份 SQL 迁移，%d 项发现\n", len(files), reported)
	return errors.Join(failures...)
}

func compare(out io.Writer, path string, sql []byte, diags []diagnostic, old historicalFile) error {
	changed := old.digest != "" && fmt.Sprintf("%x", sha256.Sum256(sql)) != old.digest
	var failures []error
	if changed {
		failures = append(failures, fmt.Errorf("%s: 历史迁移 SHA-256 已变化（PG-52）", path))
	}
	for _, d := range diags {
		pos := position{d.Rule, d.Line + 1, d.Column + 1, d.ColumnEnd + 1}
		where := fmt.Sprintf("%s:%d:%d: %s: %s", path, pos.line, pos.start, pos.rule, d.Message)
		reason, known := old.columns[pos]
		if !known || changed || d.LineEnd != d.Line {
			failures = append(failures, errors.New(where))
			continue
		}
		fmt.Fprintf(out, "[历史待评审] %s（%s）\n", where, reason)
		delete(old.columns, pos)
	}
	for pos := range old.columns {
		failures = append(failures, fmt.Errorf("%s:%d:%d: 历史发现缺失或范围变化 %s", path, pos.line, pos.start, pos.rule))
	}
	return errors.Join(failures...)
}

func squawk(ctx context.Context, up string, tx bool) ([]diagnostic, error) {
	const emptyConfig = os.DevNull // 避免读入用户目录下的规则豁免。
	cmd := exec.CommandContext(ctx, ".cache/tools/bin/squawk", "check", "--config", emptyConfig,
		"--pg-version", "17", "--reporter", "json", "--stdin-filepath", "migration.sql")
	if tx {
		cmd.Args = append(cmd.Args, "--assume-in-transaction")
	} else {
		cmd.Args = append(cmd.Args, "--no-assume-in-transaction")
	}
	cmd.Stdin = strings.NewReader(up)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	result, err := cmd.Output()
	// 有诊断时 Squawk 返回 1。只有同时拿到可解析的非空报告才把它当作正常结果。
	if err != nil {
		if e, ok := errors.AsType[*exec.ExitError](err); !ok || e.ExitCode() != 1 {
			return nil, fmt.Errorf("运行 Squawk: %w %s", err, stderr.String())
		}
	}
	var diags []diagnostic
	if decodeErr := json.Unmarshal(result, &diags); decodeErr != nil {
		return nil, fmt.Errorf("解析 Squawk 报告: %w %s", decodeErr, stderr.String())
	}
	if diags == nil || (err != nil && len(diags) == 0) || stderr.Len() > 0 {
		return nil, fmt.Errorf("收到异常 Squawk 报告: %s", stderr.String())
	}
	return diags, nil
}

// forwardSQL 只检查线上执行的 Up（PG-50）。用迁移角色的实际超时（PG-42）
// 替换 Up 注释，保持诊断行号一致。不会写回文件，也不会向数据库发送任何语句。
func forwardSQL(sql []byte) (string, bool, error) {
	const timeouts = "SET lock_timeout = '5s'; SET statement_timeout = '15min';"
	scoped := regexp.MustCompile(`^--\s*squawk-ignore\s+[a-z][a-z-]+(,\s*[a-z][a-z-]+)*$`)
	lines := strings.Split(string(sql), "\n")
	up, end, tx := -1, len(lines), true
	for i, line := range lines {
		line = strings.TrimSpace(line)
		if strings.Contains(line, "squawk-ignore") && !scoped.MatchString(line) {
			return "", false, fmt.Errorf("第 %d 行只允许显式列出规则名的单条语句豁免（PG-57）", i+1)
		}
		switch gooseCommand(line) {
		case "UP":
			if up >= 0 {
				return "", false, errors.New("重复的 goose Up")
			}
			up = i
			lines[i] = timeouts
		case "DOWN":
			if up < 0 || end != len(lines) {
				return "", false, errors.New("无效的 goose Down")
			}
			end = i
		case "NO TRANSACTION":
			tx = false
		}
	}
	if up < 0 || strings.TrimSpace(strings.Join(lines[up+1:end], "\n")) == "" {
		return "", false, errors.New("缺少 goose Up 或其内容为空")
	}
	return strings.Join(lines[:end], "\n"), tx, nil
}

// 与 goose 的 extractAnnotation 一致，标记 +goose 区分大小写，命令名不区分。
func gooseCommand(line string) string {
	if !strings.HasPrefix(line, "--") || !strings.Contains(line, "+goose") {
		return ""
	}
	cmd := strings.ReplaceAll(line, "--", "")
	cmd = strings.Replace(cmd, "+goose", "", 1)
	return strings.ToUpper(strings.TrimSpace(cmd))
}
