// Command covercheck 汇总多模块的覆盖率文件，并按路径规则执行覆盖率门禁。
//
// 用法：
//
//	covercheck -dir .cache/cover -module-root github.com/dengxinlin/iot-platform \
//	    -rule 'pkg/=80' -rule '/internal/biz/=70'
//
// 规则格式为「路径片段=最低百分比」：以 / 开头表示路径中任意位置包含该片段，
// 否则表示相对 module-root 的路径前缀。生成代码与 mock 不计入统计。
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type ruleList []string

func (r *ruleList) String() string     { return strings.Join(*r, ",") }
func (r *ruleList) Set(v string) error { *r = append(*r, v); return nil }

type threshold struct {
	pattern string
	min     float64
}

// block 以「文件:起止位置」唯一标识一个语句块。
type block struct {
	stmts   int
	covered bool
}

func main() {
	dir := flag.String("dir", ".cache/cover", "覆盖率文件目录（*.out）")
	moduleRoot := flag.String("module-root", "", "模块根路径前缀")
	var rules ruleList
	flag.Var(&rules, "rule", "门禁规则：路径片段=最低百分比，可重复")
	flag.Parse()

	ths, err := parseRules(rules)
	if err != nil {
		fmt.Fprintln(os.Stderr, "covercheck:", err)
		os.Exit(2)
	}
	blocks, err := loadProfiles(*dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "covercheck:", err)
		os.Exit(2)
	}
	if !report(blocks, ths, strings.TrimSuffix(*moduleRoot, "/")+"/") {
		os.Exit(1)
	}
}

func parseRules(rules []string) ([]threshold, error) {
	out := make([]threshold, 0, len(rules))
	for _, r := range rules {
		pattern, pct, ok := strings.Cut(r, "=")
		if !ok {
			return nil, fmt.Errorf("规则格式错误：%q", r)
		}
		v, err := strconv.ParseFloat(pct, 64)
		if err != nil {
			return nil, fmt.Errorf("规则百分比错误：%q: %w", r, err)
		}
		out = append(out, threshold{pattern: pattern, min: v})
	}
	return out, nil
}

func loadProfiles(dir string) (map[string]block, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.out"))
	if err != nil {
		return nil, fmt.Errorf("查找覆盖率文件: %w", err)
	}
	if len(files) == 0 {
		return nil, errors.New("未找到覆盖率文件，请先执行 make test")
	}
	blocks := map[string]block{}
	for _, f := range files {
		if err := loadProfile(f, blocks); err != nil {
			return nil, err
		}
	}
	return blocks, nil
}

func loadProfile(name string, blocks map[string]block) error {
	fh, err := os.Open(filepath.Clean(name))
	if err != nil {
		return fmt.Errorf("打开 %s: %w", name, err)
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "mode:") || line == "" {
			continue
		}
		// 格式：file:startLine.startCol,endLine.endCol numStmts count
		fields := strings.Fields(line)
		if len(fields) != 3 {
			continue
		}
		stmts, err1 := strconv.Atoi(fields[1])
		count, err2 := strconv.Atoi(fields[2])
		if err1 != nil || err2 != nil || excluded(fields[0]) {
			continue
		}
		prev := blocks[fields[0]]
		blocks[fields[0]] = block{stmts: stmts, covered: prev.covered || count > 0}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("读取 %s: %w", name, err)
	}
	return nil
}

// excluded 排除生成代码与测试辅助代码。
func excluded(key string) bool {
	file, _, _ := strings.Cut(key, ":")
	base := filepath.Base(file)
	return strings.HasSuffix(base, ".pb.go") || strings.HasSuffix(base, ".pb.gw.go") ||
		strings.HasSuffix(base, ".sql.go") || strings.HasPrefix(base, "mock_") ||
		strings.Contains(file, "/gen/") || strings.Contains(file, "/testutil/")
}

func report(blocks map[string]block, ths []threshold, prefix string) bool {
	type agg struct{ total, covered int }
	sums := make([]agg, len(ths))
	for key, b := range blocks {
		file, _, _ := strings.Cut(key, ":")
		rel := strings.TrimPrefix(file, prefix)
		for i, th := range ths {
			if matches(rel, th.pattern) {
				sums[i].total += b.stmts
				if b.covered {
					sums[i].covered += b.stmts
				}
			}
		}
	}
	ok := true
	idx := make([]int, len(ths))
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(a, b int) bool { return ths[idx[a]].pattern < ths[idx[b]].pattern })
	for _, i := range idx {
		th, s := ths[i], sums[i]
		if s.total == 0 {
			fmt.Fprintf(os.Stdout, "- %-18s 无可统计代码，跳过\n", th.pattern)
			continue
		}
		pct := float64(s.covered) * 100 / float64(s.total)
		mark := "✓"
		if pct < th.min {
			mark, ok = "✗", false
		}
		fmt.Fprintf(os.Stdout, "%s %-18s 覆盖率 %6.2f%%（要求 ≥ %.0f%%，语句 %d/%d）\n",
			mark, th.pattern, pct, th.min, s.covered, s.total)
	}
	return ok
}

func matches(rel, pattern string) bool {
	if strings.HasPrefix(pattern, "/") {
		return strings.Contains("/"+rel, pattern)
	}
	return strings.HasPrefix(rel, pattern)
}
