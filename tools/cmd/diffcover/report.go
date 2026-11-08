package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// fileResult 是单个文件的变更行覆盖情况。
type fileResult struct {
	name    string
	covered int
	total   int
	missed  []int
}

// report 汇总变更行覆盖率。
type report struct {
	base    string
	min     float64
	files   []fileResult
	noData  []string
	covered int
	total   int
}

// buildReport 按文件名排序计算每个文件与整体的变更行覆盖率。
func buildReport(changes fileChanges, prof profiles, minPct float64) *report {
	rep := &report{min: minPct}
	names := make([]string, 0, len(changes))
	for name := range changes {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		states, ok := prof.lineStates(name, changes[name])
		if !ok {
			rep.noData = append(rep.noData, name)
			continue
		}
		res := fileResult{name: name}
		for l, st := range states {
			switch st {
			case stateCovered:
				res.covered++
			case stateMissed:
				res.missed = append(res.missed, l)
			case stateNone:
			}
		}
		res.total = res.covered + len(res.missed)
		if res.total == 0 {
			continue
		}
		slices.Sort(res.missed)
		rep.files = append(rep.files, res)
		rep.covered += res.covered
		rep.total += res.total
	}
	return rep
}

// percent 返回整体变更行覆盖率；没有可统计的变更行时为 100。
func (r *report) percent() float64 {
	if r.total == 0 {
		return 100
	}
	return float64(r.covered) * 100 / float64(r.total)
}

func (r *report) passed() bool { return r.percent() >= r.min }

func (r *report) writeText(w io.Writer) {
	if r.total == 0 {
		fmt.Fprintf(w, "✓ 相对 %s 没有可统计的变更语句，跳过变更行覆盖率门禁\n", r.base)
		r.writeNoData(w)
		return
	}
	for _, f := range r.files {
		mark := "✓"
		if len(f.missed) > 0 {
			mark = "·"
		}
		fmt.Fprintf(w, "%s %-60s %6.2f%%（%d/%d）", mark, f.name, pct(f.covered, f.total), f.covered, f.total)
		if len(f.missed) > 0 {
			fmt.Fprintf(w, " 未覆盖行：%s", formatRanges(f.missed))
		}
		fmt.Fprintln(w)
	}
	r.writeNoData(w)
	mark := "✓"
	if !r.passed() {
		mark = "✗"
	}
	fmt.Fprintf(w, "%s 变更行覆盖率 %.2f%%（要求 ≥ %.0f%%，变更语句行 %d/%d，基线 %s）\n",
		mark, r.percent(), r.min, r.covered, r.total, r.base)
}

func (r *report) writeNoData(w io.Writer) {
	for _, name := range r.noData {
		fmt.Fprintf(w, "- %s 没有覆盖率数据（不在任何覆盖率文件中，例如所在模块未参与测试或被构建约束排除），不计入统计\n", name)
	}
}

// writeMarkdown 输出 Markdown 格式的报告（用于 GitHub Step Summary）。
func (r *report) writeMarkdown(w io.Writer) {
	status := "通过"
	if !r.passed() {
		status = "未通过"
	}
	fmt.Fprintf(w, "### 变更行覆盖率：%.2f%%（%s，要求 ≥ %.0f%%）\n\n", r.percent(), status, r.min)
	fmt.Fprintf(w, "基线 `%s`，变更语句行 %d/%d。\n\n", r.base, r.covered, r.total)
	if len(r.files) > 0 {
		fmt.Fprintln(w, "| 文件 | 覆盖率 | 已覆盖 / 变更语句行 | 未覆盖行 |")
		fmt.Fprintln(w, "|---|---|---|---|")
		for _, f := range r.files {
			fmt.Fprintf(w, "| `%s` | %.2f%% | %d/%d | %s |\n",
				f.name, pct(f.covered, f.total), f.covered, f.total, formatRanges(f.missed))
		}
		fmt.Fprintln(w)
	}
	if len(r.noData) > 0 {
		fmt.Fprintln(w, "没有覆盖率数据、未计入统计的文件：")
		fmt.Fprintln(w)
		for _, name := range r.noData {
			fmt.Fprintf(w, "- `%s`\n", name)
		}
		fmt.Fprintln(w)
	}
}

// appendSummary 把 Markdown 报告追加到指定文件。
func appendSummary(name string, r *report) error {
	fh, err := os.OpenFile(filepath.Clean(name), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("打开 %s: %w", name, err)
	}
	r.writeMarkdown(fh)
	if err := fh.Close(); err != nil {
		return fmt.Errorf("写入 %s: %w", name, err)
	}
	return nil
}

func pct(covered, total int) float64 {
	if total == 0 {
		return 100
	}
	return float64(covered) * 100 / float64(total)
}

// formatRanges 把有序行号压缩为区间表示，例如 [1 2 3 7] → "1-3, 7"。
func formatRanges(lines []int) string {
	if len(lines) == 0 {
		return "-"
	}
	var b strings.Builder
	start, prev := lines[0], lines[0]
	flush := func() {
		if b.Len() > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Itoa(start))
		if prev != start {
			b.WriteString("-")
			b.WriteString(strconv.Itoa(prev))
		}
	}
	for _, l := range lines[1:] {
		if l == prev+1 {
			prev = l
			continue
		}
		flush()
		start, prev = l, l
	}
	flush()
	return b.String()
}
