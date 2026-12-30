// Command diffcover 计算变更行覆盖率并执行门禁（测试规范：变更行覆盖率 ≥ 80%）。
//
// 用法：
//
//	make cover-diff BASE=origin/main [SUMMARY=$GITHUB_STEP_SUMMARY]
//
// 处理流程：
//
//  1. 取 base 与 HEAD 的 merge-base，执行 git diff -U0 <merge-base> -- '*.go' 得到 Go 文件的新增行
//     （含工作区未提交的改动），未跟踪的 Go 文件视为整文件新增（可用 -untracked=false 关闭）；
//  2. 只统计非测试、非生成的 Go 文件：排除 _test.go、顶层 third_party/、testdata/、testutil/ 与带有
//     「// Code generated ... DO NOT EDIT.」文件头的生成代码；
//  3. 读取各 -dir 下全部 *.out 单元覆盖率文件和 -integration 指定的集成覆盖率文件，核对集成摘要，把导入路径去掉
//     -module-root 前缀映射为仓库相对路径（各模块路径与目录一一对应），同一语句块在多个文件中出现时
//     任一次执行即视为已覆盖；不存在的目录视为空目录，但至少要有一个单元覆盖率文件；
//  4. 变更行落在任一已执行的语句块内记为已覆盖，只落在未执行的语句块内记为未覆盖，
//     不在任何语句块行范围内的行（函数签名、块外的注释与空行、类型与变量声明等）不计入；
//  5. 已覆盖 / 可统计变更行低于 -min 时退出码为 1；参数或环境错误时退出码为 2。
//
// 覆盖率文件按包写入语句块：没有任何测试的包，其语句块以执行次数 0 出现在覆盖率文件中（Go 1.22 起），
// 计为未覆盖。只由集成测试覆盖的代码（例如 data 层仓储），需要同时提供 make test-integration 以
// -coverpkg=./... 生成的覆盖率文件（.cache/cover-integration），否则会被计为未覆盖。
// 有变更但不在任何覆盖率文件中的 Go 文件（例如所在模块未参与测试、或被构建约束排除）单独列出提示，不计入分母。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
)

// 退出码约定。
const (
	exitOK    = 0
	exitBelow = 1
	exitError = 2
)

// options 为命令行参数。
type options struct {
	base        string
	repo        string
	dirs        dirList
	integration []string
	moduleRoot  string
	summary     string
	min         float64
	untracked   bool
}

// dirList 是可重复指定的 -dir 参数。
type dirList []string

func (d *dirList) String() string { return strings.Join(*d, ",") }

// Set 追加一个目录。
func (d *dirList) Set(v string) error {
	if v == "" {
		return errors.New("目录不能为空")
	}
	*d = append(*d, v)
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run 解析参数并执行门禁，返回进程退出码。
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts, err := parseFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		fmt.Fprintln(stderr, "diffcover:", err)
		return exitError
	}
	rep, err := evaluate(ctx, opts)
	if err != nil {
		fmt.Fprintln(stderr, "diffcover:", err)
		return exitError
	}
	if len(opts.integration) != 0 {
		fmt.Fprintf(stdout, ">> 合并 %d 份已核验的集成覆盖率\n", len(opts.integration))
	}
	rep.writeText(stdout)
	if opts.summary != "" {
		if err := appendSummary(opts.summary, rep); err != nil {
			fmt.Fprintln(stderr, "diffcover:", err)
			return exitError
		}
	}
	if !rep.passed() {
		return exitBelow
	}
	return exitOK
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	fs := flag.NewFlagSet("diffcover", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o options
	fs.StringVar(&o.base, "base", "", "对比基线（分支、tag 或提交，例如 origin/main），必填")
	fs.StringVar(&o.repo, "repo", ".", "git 仓库内任意目录")
	fs.Var(&o.dirs, "dir", "单元覆盖率目录（*.out），可重复；默认 .cache/cover")
	fs.Func("integration", "集成覆盖率 sha256:文件路径，由 make cover-diff 提供，可重复", func(value string) error {
		o.integration = append(o.integration, value)
		return nil
	})
	fs.StringVar(&o.moduleRoot, "module-root", "", "模块根路径前缀，例如 github.com/linxin2429/Starling，必填")
	fs.StringVar(&o.summary, "summary", "", "以 Markdown 追加写入报告的文件（例如 $GITHUB_STEP_SUMMARY），可选")
	fs.Float64Var(&o.min, "min", 80, "变更行覆盖率下限（百分比）")
	fs.BoolVar(&o.untracked, "untracked", true, "把未跟踪的 Go 文件计为整文件新增")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if len(o.dirs) == 0 {
		o.dirs = dirList{".cache/cover"}
	}
	switch {
	case fs.NArg() > 0:
		return o, fmt.Errorf("不接受位置参数：%v", fs.Args())
	case o.base == "":
		return o, errors.New("缺少 -base")
	case o.moduleRoot == "":
		return o, errors.New("缺少 -module-root")
	case o.min < 0 || o.min > 100:
		return o, fmt.Errorf("-min 必须在 0～100 之间：%v", o.min)
	}
	return o, nil
}

// evaluate 收集变更行与覆盖率数据并生成报告。
func evaluate(ctx context.Context, o options) (*report, error) {
	g, err := openRepo(ctx, o.repo)
	if err != nil {
		return nil, err
	}
	changes, err := g.changedLines(ctx, o.base, o.untracked)
	if err != nil {
		return nil, err
	}
	changes, err = filterSources(g.root, changes)
	if err != nil {
		return nil, err
	}
	prof, err := loadProfiles(o.dirs, o.integration, o.moduleRoot)
	if err != nil {
		return nil, err
	}
	rep := buildReport(changes, prof, o.min)
	rep.base = o.base
	return rep, nil
}
