package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// lineSet 是某个文件中变更行号（从 1 开始）的集合。
type lineSet map[int]struct{}

// fileChanges 以仓库相对路径（/ 分隔）为键记录各文件的变更行。
type fileChanges map[string]lineSet

func (c fileChanges) add(file string, from, count int) {
	if count <= 0 {
		return
	}
	set, ok := c[file]
	if !ok {
		set = lineSet{}
		c[file] = set
	}
	for l := from; l < from+count; l++ {
		set[l] = struct{}{}
	}
}

// gitRepo 在仓库根目录执行 git 命令。
type gitRepo struct {
	root string
}

// openRepo 定位 dir 所在仓库的根目录。
func openRepo(ctx context.Context, dir string) (*gitRepo, error) {
	out, err := runGit(ctx, dir, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, err
	}
	return &gitRepo{root: strings.TrimSpace(string(out))}, nil
}

// changedLines 返回相对 base 与 HEAD 的 merge-base 新增或修改的行（含工作区未提交的改动）。
func (g *gitRepo) changedLines(ctx context.Context, base string, untracked bool) (fileChanges, error) {
	mb, err := runGit(ctx, g.root, "merge-base", base, "HEAD")
	if err != nil {
		return nil, fmt.Errorf("计算 %s 与 HEAD 的 merge-base: %w", base, err)
	}
	// 只取 Go 文件的 diff（pathspec 中的 * 可跨目录匹配），其他文件既不统计也不必解析
	diff, err := runGit(ctx, g.root, "-c", "core.quotePath=false", "diff", "-U0", "--no-color",
		"--no-ext-diff", "--diff-filter=AMRC", strings.TrimSpace(string(mb)), "--", "*.go")
	if err != nil {
		return nil, err
	}
	changes, err := parseDiff(bytes.NewReader(diff))
	if err != nil {
		return nil, err
	}
	if !untracked {
		return changes, nil
	}
	others, err := runGit(ctx, g.root, "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil {
		return nil, err
	}
	for name := range strings.SplitSeq(string(others), "\x00") {
		if !strings.HasSuffix(name, ".go") {
			continue
		}
		n, err := countLines(filepath.Join(g.root, filepath.FromSlash(name)))
		if err != nil {
			return nil, err
		}
		changes.add(name, 1, n)
	}
	return changes, nil
}

func runGit(ctx context.Context, dir string, args ...string) ([]byte, error) {
	// 参数来自本工具固定的子命令与用户给定的基线 ref，不经过 shell。
	cmd := exec.CommandContext(ctx, "git", args...) //nolint:gosec // 见上方说明
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// hunkRE 匹配 unified diff 的块头，捕获新文件一侧的起始行与行数。
var hunkRE = regexp.MustCompile(`^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@`)

// parseDiff 解析 -U0 的 unified diff：每个块头中新文件一侧的范围即为新增行。
//
// 解析器区分文件头与块内容两种状态：只有在「diff --git」之后、第一个块头之前出现的「+++ 」行才是文件头；
// 进入块之后，以「+」「-」「 」「\」开头的行都是内容行，直接跳过（内容本身可能以「++ 」开头，
// 在 diff 中就成了「+++ 」）。逐行读取不限制行长，超长的内容行不会导致失败。
func parseDiff(r io.Reader) (fileChanges, error) {
	changes := fileChanges{}
	br := bufio.NewReader(r)
	current := ""
	inHunk := false
	for {
		raw, readErr := br.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, fmt.Errorf("读取 diff: %w", readErr)
		}
		if raw != "" {
			line := strings.TrimSuffix(raw, "\n")
			switch {
			case strings.HasPrefix(line, "diff --git "):
				current, inHunk = "", false
			case strings.HasPrefix(line, "@@ "):
				inHunk = true
				if err := addHunk(changes, current, line); err != nil {
					return nil, err
				}
			case inHunk:
				// 块内容行（+ / - / 空格 / \ No newline at end of file），不参与解析
			case strings.HasPrefix(line, "+++ "):
				name, err := diffPath(strings.TrimPrefix(line, "+++ "))
				if err != nil {
					return nil, err
				}
				current = name
			}
		}
		if errors.Is(readErr, io.EOF) {
			return changes, nil
		}
	}
}

// addHunk 把块头中新文件一侧的行范围记入 file 的变更行；file 为空（已删除或二进制文件）时忽略。
func addHunk(changes fileChanges, file, header string) error {
	if file == "" {
		return nil
	}
	m := hunkRE.FindStringSubmatch(header)
	if m == nil {
		return fmt.Errorf("无法解析的块头：%q", header)
	}
	from, _ := strconv.Atoi(m[1]) // 正则已保证是数字
	count := 1
	if m[2] != "" {
		count, _ = strconv.Atoi(m[2])
	}
	changes.add(file, from, count)
	return nil
}

// diffPath 把「+++ b/<路径>」中的路径还原为仓库相对路径；/dev/null 返回空串。
func diffPath(s string) (string, error) {
	s = strings.TrimSuffix(s, "\t")
	if s == "/dev/null" {
		return "", nil
	}
	if strings.HasPrefix(s, `"`) {
		u, err := strconv.Unquote(s)
		if err != nil {
			return "", fmt.Errorf("无法解析的路径：%s: %w", s, err)
		}
		s = u
	}
	name, ok := strings.CutPrefix(s, "b/")
	if !ok {
		return "", fmt.Errorf("意外的路径格式：%q", s)
	}
	return name, nil
}

func countLines(name string) (int, error) {
	data, err := os.ReadFile(filepath.Clean(name))
	if err != nil {
		return 0, fmt.Errorf("读取 %s: %w", name, err)
	}
	if len(data) == 0 {
		return 0, nil
	}
	n := bytes.Count(data, []byte{'\n'})
	if data[len(data)-1] != '\n' {
		n++
	}
	return n, nil
}

// generatedRE 是 Go 官方约定的生成代码标记（见 go help generate）。
var generatedRE = regexp.MustCompile(`^// Code generated .* DO NOT EDIT\.$`)

// filterSources 只保留需要统计的 Go 源文件：排除测试文件、testdata、测试辅助包 testutil（与 covercheck 一致）
// 与生成代码。仓库顶层 third_party 为独立运行测试的上游 fork（DEP-50）。
func filterSources(root string, changes fileChanges) (fileChanges, error) {
	out := fileChanges{}
	for name, lines := range changes {
		if !isSourceCandidate(name) {
			continue
		}
		gen, err := isGenerated(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil {
			return nil, err
		}
		if !gen {
			out[name] = lines
		}
	}
	return out, nil
}

func isSourceCandidate(name string) bool {
	if path.Ext(name) != ".go" || strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, "third_party/") {
		return false
	}
	for seg := range strings.SplitSeq(path.Dir(name), "/") {
		if seg == "testdata" || seg == "testutil" {
			return false
		}
	}
	return true
}

// isGenerated 判断文件在 package 子句之前是否带有生成代码标记；文件不存在时视为非生成代码。
func isGenerated(name string) (bool, error) {
	fh, err := os.Open(filepath.Clean(name))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("打开 %s: %w", name, err)
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := strings.TrimSuffix(sc.Text(), "\r")
		if generatedRE.MatchString(line) {
			return true, nil
		}
		if strings.HasPrefix(line, "package ") {
			return false, nil
		}
	}
	if err := sc.Err(); err != nil {
		return false, fmt.Errorf("读取 %s: %w", name, err)
	}
	return false, nil
}
