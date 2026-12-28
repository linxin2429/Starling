// n1check 仅从受限的本地证据目录生成离线报告，不读取凭据、不执行外发。
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/internal/notifycheck"
)

const usage = "IOT_TEST_SUITE=interop n1check -dir <directory> -plan-sha256 <hex> [-receipts]\n"

func main() {
	os.Exit(run(os.Args[1:], os.Getenv("IOT_TEST_SUITE"), os.Stdout, os.Stderr))
}

func enabled(suites string) bool {
	return slices.Contains(strings.Split(suites, ","), "interop")
}

func run(args []string, suites string, out, diagnostics io.Writer) int {
	flags := flag.NewFlagSet("n1check", flag.ContinueOnError)
	flags.SetOutput(io.Discard) // 不回显误传的输入和本地路径。
	dir := flags.String("dir", "", "证据目录")
	pinned := flags.String("plan-sha256", "", "事先封存的清单摘要")
	receipts := flags.Bool("receipts", false, "输出脱敏逐标记核对表")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || !enabled(suites) || *dir == "" || *pinned == "" {
		_, _ = fmt.Fprint(diagnostics, usage)
		return 4
	}
	report := notifycheck.Check(*dir, *pinned, clock.Real().Now())
	if err := report.Write(out, *receipts); err != nil {
		_, _ = fmt.Fprintln(diagnostics, "无法写入核对结果")
		return 4
	}
	return report.ExitCode()
}
