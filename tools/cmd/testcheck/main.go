// Command testcheck 检查能从语法判定、曾造成偶发失败的测试写法（规则见 docs/standards/testing.md）：
//
//  1. Eventually、Never 的条件在另一个协程中运行，其中不得用外层用例的 require 或 Fatal 退出（TEST-11）；
//  2. 以 NATSImage 启动的容器必须等待启动日志，不能只等端口可连（TEST-30）。
//
// 夹具和压测工具也会轮询和启动容器，因此扫描全部 Go 文件。只看语法，不展开条件中调用的辅助函数，
// 不追踪以变量传入的条件，也不识别 require.New 和 testcontainers.GenericContainer。
package main

import (
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"slices"
	"strings"
)

func main() {
	root := flag.String("root", ".", "仓库根目录")
	flag.Parse()

	files, violations, err := check(os.DirFS(*root))
	if err != nil {
		fmt.Fprintln(os.Stderr, "testcheck:", err)
		os.Exit(2)
	}
	if len(violations) > 0 {
		for _, v := range violations {
			fmt.Fprintln(os.Stderr, "✗", v)
		}
		os.Exit(1)
	}
	fmt.Fprintf(os.Stdout, "✓ 测试写法检查通过（%d 个文件）\n", files)
}

func check(root fs.FS) (files int, violations []string, err error) {
	set := token.NewFileSet()
	err = fs.WalkDir(root, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			hidden := path != "." && strings.HasPrefix(d.Name(), ".")
			if hidden || path == "third_party" || path == "tmp" || path == "api/gen" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		src, err := fs.ReadFile(root, path)
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(set, path, src, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		files++
		violations = append(violations, inspect(set, file)...)
		return nil
	})
	if err == nil && files == 0 {
		err = errors.New("未找到 Go 文件")
	}
	return files, violations, err
}

func inspect(set *token.FileSet, file *ast.File) []string {
	var out []string
	report := func(n ast.Node, msg string) { out = append(out, fmt.Sprintf("%s: %s", set.Position(n.Pos()), msg)) }
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch _, name := callee(call); strings.TrimSuffix(name, "f") {
		case "Eventually", "Never":
			for _, exit := range outerExits(call) {
				report(exit, name+" 的条件在另一个协程中运行，在这里退出用例会一直等到超时。"+
					"改用 EventuallyWithT，断言传入 CollectT（TEST-11）")
			}
		case "EventuallyWithT":
			for _, exit := range outerExits(call) {
				report(exit, name+" 只根据 CollectT 判断本轮是否通过，用外层用例断言失败时会当作通过并停止轮询。"+
					"断言传入 CollectT（TEST-11）")
			}
		case "Run":
			if startsNATS(call) && !mentions(call, "NATSReady") && !mentions(call, "ForLog") {
				report(call, "NATS 镜像不含 shell，只等端口会早于服务监听。加上 testutil.NATSReady()（TEST-30）")
			}
		}
		return true
	})
	return out
}

func callee(call *ast.CallExpr) (receiver, name string) {
	s, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	return types.ExprString(s.X), s.Sel.Name
}

// outerExits 返回轮询条件中会以外层用例身份结束协程的调用。EventuallyWithT 的条件用自己的参数断言时不计入。
func outerExits(poll *ast.CallExpr) []*ast.CallExpr {
	if len(poll.Args) < 2 {
		return nil
	}
	cond, ok := poll.Args[1].(*ast.FuncLit)
	if !ok {
		return nil
	}
	own := ""
	if params := cond.Type.Params.List; len(params) == 1 && len(params[0].Names) == 1 {
		own = params[0].Names[0].Name
	}
	outer := types.ExprString(poll.Args[0])
	var out []*ast.CallExpr
	ast.Inspect(cond.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		receiver, name := callee(call)
		switch {
		case len(call.Args) > 0 && types.ExprString(call.Args[0]) != own &&
			(receiver == "require" || receiver == "assert" && strings.HasPrefix(name, "FailNow")):
			out = append(out, call)
		case receiver == outer && receiver != own &&
			slices.Contains([]string{"Fatal", "Fatalf", "FailNow", "Skip", "Skipf", "SkipNow"}, name):
			out = append(out, call)
		}
		return true
	})
	return out
}

// startsNATS 识别 Run(ctx, NATSImage, ...)。拼接出的镜像名（如带 shell 的 alpine 变体）不受此限制。
func startsNATS(call *ast.CallExpr) bool {
	if len(call.Args) < 2 {
		return false
	}
	switch image := call.Args[1].(type) {
	case *ast.Ident:
		return image.Name == "NATSImage"
	case *ast.SelectorExpr:
		return image.Sel.Name == "NATSImage"
	}
	return false
}

func mentions(call *ast.CallExpr, name string) bool {
	found := false
	for _, arg := range call.Args {
		ast.Inspect(arg, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && id.Name == name {
				found = true
			}
			return !found
		})
	}
	return found
}
