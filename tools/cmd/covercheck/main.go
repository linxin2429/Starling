// Command covercheck 汇总多模块的覆盖率文件，并按路径规则执行覆盖率门禁。
//
// 用法：
//
//	covercheck -dir .cache/cover -module-root github.com/dengxinlin/iot-platform \
//	    -rule 'pkg/=80' -rule 'services/*/internal/biz/=70'
//
// 规则格式为「路径片段=最低百分比」：
//
//   - 以 / 开头表示路径中任意位置包含该片段，例如 /internal/biz/；
//   - 否则表示相对 module-root 的路径前缀，例如 pkg/；
//   - 前缀中的 * 匹配恰好一个路径段，并按匹配结果分组、每组单独判定。
//     例如 services/*/internal/biz/ 会对 services/device/internal/biz/、services/iam/internal/biz/
//     分别统计，避免一个服务的高覆盖率掩盖另一个服务。
//
// 生成代码与 mock 不计入统计。
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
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

// agg 是一组语句的覆盖统计。
type agg struct{ total, covered int }

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run 执行门禁并返回退出码：0 通过，1 未达标，2 参数或输入错误。
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("covercheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", ".cache/cover", "覆盖率文件目录（*.out）")
	moduleRoot := fs.String("module-root", "", "模块根路径前缀")
	var rules ruleList
	fs.Var(&rules, "rule", "门禁规则：路径片段=最低百分比，可重复；前缀中的 * 匹配一个路径段并分组统计")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	ths, err := parseRules(rules)
	if err != nil {
		fmt.Fprintln(stderr, "covercheck:", err)
		return 2
	}
	blocks, err := loadProfiles(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "covercheck:", err)
		return 2
	}
	if !report(stdout, blocks, ths, strings.TrimSuffix(*moduleRoot, "/")+"/") {
		return 1
	}
	return 0
}

func parseRules(rules []string) ([]threshold, error) {
	out := make([]threshold, 0, len(rules))
	for _, r := range rules {
		pattern, pct, ok := strings.Cut(r, "=")
		if !ok || pattern == "" {
			return nil, fmt.Errorf("规则格式错误：%q", r)
		}
		v, err := strconv.ParseFloat(pct, 64)
		if err != nil {
			return nil, fmt.Errorf("规则百分比错误：%q: %w", r, err)
		}
		if v < 0 || v > 100 {
			return nil, fmt.Errorf("规则百分比超出 0–100：%q", r)
		}
		if strings.HasPrefix(pattern, "/") && strings.Contains(pattern, "*") {
			return nil, fmt.Errorf("通配符只能用于前缀规则（不以 / 开头）：%q", r)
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

// aggregate 按规则统计覆盖率：键为分组名（无通配符时即规则本身），每条规则一个分组表。
func aggregate(blocks map[string]block, ths []threshold, prefix string) []map[string]*agg {
	sums := make([]map[string]*agg, len(ths))
	for i := range sums {
		sums[i] = map[string]*agg{}
	}
	for key, b := range blocks {
		file, _, _ := strings.Cut(key, ":")
		rel := strings.TrimPrefix(file, prefix)
		for i, th := range ths {
			group, ok := match(rel, th.pattern)
			if !ok {
				continue
			}
			s := sums[i][group]
			if s == nil {
				s = &agg{}
				sums[i][group] = s
			}
			s.total += b.stmts
			if b.covered {
				s.covered += b.stmts
			}
		}
	}
	return sums
}

func report(w io.Writer, blocks map[string]block, ths []threshold, prefix string) bool {
	sums := aggregate(blocks, ths, prefix)
	idx := make([]int, len(ths))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool { return ths[idx[a]].pattern < ths[idx[b]].pattern })
	ok := true
	for _, i := range idx {
		th := ths[i]
		if len(sums[i]) == 0 {
			fmt.Fprintf(w, "- %-32s 无可统计代码，跳过\n", th.pattern)
			continue
		}
		groups := make([]string, 0, len(sums[i]))
		for g := range sums[i] {
			groups = append(groups, g)
		}
		sort.Strings(groups)
		for _, g := range groups {
			if !reportLine(w, g, th.min, sums[i][g]) {
				ok = false
			}
		}
	}
	return ok
}

// reportLine 输出一组的结果，返回是否达标；没有语句的分组视为达标。
func reportLine(w io.Writer, name string, minPct float64, s *agg) bool {
	if s.total == 0 {
		fmt.Fprintf(w, "- %-32s 无可统计语句，跳过\n", name)
		return true
	}
	pct := float64(s.covered) * 100 / float64(s.total)
	mark, pass := "✓", true
	if pct < minPct {
		mark, pass = "✗", false
	}
	fmt.Fprintf(w, "%s %-32s 覆盖率 %6.2f%%（要求 ≥ %.0f%%，语句 %d/%d）\n",
		mark, name, pct, minPct, s.covered, s.total)
	return pass
}

// match 判断相对路径是否命中规则，返回统计分组名：
// 任意位置规则与无通配符的前缀规则返回规则本身；含 * 的前缀规则返回把 * 替换为实际路径段后的前缀。
func match(rel, pattern string) (string, bool) {
	if strings.HasPrefix(pattern, "/") {
		return pattern, strings.Contains("/"+rel, pattern)
	}
	if !strings.Contains(pattern, "*") {
		return pattern, strings.HasPrefix(rel, pattern)
	}
	pSegs := strings.Split(pattern, "/")
	rSegs := strings.Split(rel, "/")
	// 前缀规则以 / 结尾时最后一段为空，只需匹配前面的路径段（目录），且文件必须位于其下。
	dirs := pSegs
	if pSegs[len(pSegs)-1] == "" {
		dirs = pSegs[:len(pSegs)-1]
		if len(rSegs) <= len(dirs) {
			return "", false
		}
	}
	if len(rSegs) < len(dirs) {
		return "", false
	}
	for i, p := range dirs {
		last := i == len(dirs)-1 && len(dirs) == len(pSegs)
		switch {
		case p == "*":
			if rSegs[i] == "" {
				return "", false
			}
		case last:
			// 不以 / 结尾的规则，最后一段按字符串前缀匹配（与无通配符规则语义一致）。
			if !strings.HasPrefix(rSegs[i], p) {
				return "", false
			}
		case rSegs[i] != p:
			return "", false
		}
	}
	group := strings.Join(rSegs[:len(dirs)], "/")
	if len(dirs) < len(pSegs) {
		group += "/"
	}
	return group, true
}
