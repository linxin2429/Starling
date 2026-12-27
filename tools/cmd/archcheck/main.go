// Command archcheck 校验多模块工作区的架构约束（规则见 docs/standards/layering.md）：
//
//  1. 模块间依赖必须符合依赖矩阵（例如服务不得依赖其他服务、protocol 不得依赖任何本地模块）；
//  2. 每个本地模块依赖都必须有指向正确相对路径的 replace，保证 GOWORK=off 时可独立构建；
//  3. 全部模块的 go / toolchain 版本与 go.work 保持一致；
//  4. tools 模块与第三方 fork 不得加入工作区；
//  5. 引用 mochi 的每个模块都要在自身 go.mod 指向同一个本地 fork（ADR-0020）。
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"golang.org/x/mod/modfile"
)

const (
	moduleRoot  = "github.com/linxin2429/Starling"
	mochiModule = "github.com/mochi-mqtt/server/v2"
	mochiDir    = "third_party/mochi-mqtt"
)

// rule 描述一类模块允许依赖的本地模块（使用相对仓库根的模块目录前缀匹配）。
type rule struct {
	// match 判断模块目录（相对路径）是否属于该类。
	match func(dir string) bool
	// allowed 判断该类模块可以依赖的本地模块目录。
	allowed func(dep string) bool
	name    string
}

func hasPrefix(prefixes ...string) func(string) bool {
	return func(s string) bool {
		for _, p := range prefixes {
			if s == p || strings.HasPrefix(s, p+"/") {
				return true
			}
		}
		return false
	}
}

func exact(names ...string) func(string) bool {
	return func(s string) bool {
		for _, n := range names {
			if s == n {
				return true
			}
		}
		return false
	}
}

func anyOf(fns ...func(string) bool) func(string) bool {
	return func(s string) bool {
		for _, fn := range fns {
			if fn(s) {
				return true
			}
		}
		return false
	}
}

// rules 为依赖矩阵，按顺序匹配第一条命中的规则。
var rules = []rule{
	{name: "api", match: exact("api"), allowed: func(string) bool { return false }},
	{name: "protocol", match: exact("protocol"), allowed: func(string) bool { return false }},
	{name: "pkg", match: exact("pkg"), allowed: exact("api")},
	{name: "sdk", match: hasPrefix("sdk"), allowed: exact("protocol")},
	{name: "services", match: hasPrefix("services"), allowed: exact("api", "pkg", "protocol")},
	{
		name:    "allinone",
		match:   exact("apps/allinone"),
		allowed: anyOf(exact("api", "pkg", "protocol"), hasPrefix("services")),
	},
	{
		name:    "apps",
		match:   hasPrefix("apps"),
		allowed: anyOf(exact("api", "pkg", "protocol"), hasPrefix("sdk")),
	},
	{name: "test", match: exact("test"), allowed: func(string) bool { return true }},
}

type module struct {
	dir  string // 相对仓库根的目录
	file *modfile.File
}

func main() {
	root := flag.String("root", ".", "仓库根目录")
	flag.Parse()

	violations, err := check(*root)
	if err != nil {
		fmt.Fprintln(os.Stderr, "archcheck:", err)
		os.Exit(2)
	}
	if len(violations) > 0 {
		for _, v := range violations {
			fmt.Fprintln(os.Stderr, "✗", v)
		}
		os.Exit(1)
	}
	fmt.Fprintln(os.Stdout, "✓ 模块架构约束检查通过")
}

func check(root string) ([]string, error) {
	work, err := readWork(root)
	if err != nil {
		return nil, err
	}
	mods := make([]module, 0, len(work.Use))
	byPath := map[string]string{} // 模块路径 → 目录
	var violations []string
	for _, rep := range work.Replace {
		if rep.Old.Path == mochiModule {
			violations = append(violations, "go.work 不得覆盖 mochi fork，各模块须独立声明 replace")
		}
	}
	for _, u := range work.Use {
		dir := filepath.ToSlash(filepath.Clean(u.Path))
		if dir == "tools" || strings.HasPrefix(dir, "tools/") {
			violations = append(violations, "tools 模块不得加入 go.work")
			continue
		}
		if dir == "third_party" || strings.HasPrefix(dir, "third_party/") {
			violations = append(violations, dir+" 是第三方 fork，不得加入 go.work")
			continue
		}
		mf, err := readMod(filepath.Join(root, dir, "go.mod"))
		if err != nil {
			return nil, err
		}
		mods = append(mods, module{dir: dir, file: mf})
		byPath[mf.Module.Mod.Path] = dir
	}
	for _, m := range mods {
		violations = append(violations, checkModule(m, work, byPath)...)
	}
	sort.Strings(violations)
	return violations, nil
}

func checkModule(m module, work *modfile.WorkFile, byPath map[string]string) []string {
	out := append(checkIdentity(m, work), checkMochi(m)...)
	r := findRule(m.dir)
	if r == nil {
		return append(out, fmt.Sprintf("%s: 未在依赖矩阵中登记，请更新 archcheck 规则与 docs/standards/layering.md", m.dir))
	}
	return append(out, checkDeps(m, r, byPath)...)
}

// checkIdentity 校验模块路径与 go / toolchain 版本。
func checkIdentity(m module, work *modfile.WorkFile) []string {
	var out []string
	wantPath := moduleRoot + "/" + m.dir
	if m.file.Module.Mod.Path != wantPath {
		out = append(out, fmt.Sprintf("%s: 模块路径应为 %s，实际为 %s", m.dir, wantPath, m.file.Module.Mod.Path))
	}
	if work.Go != nil && (m.file.Go == nil || m.file.Go.Version != work.Go.Version) {
		out = append(out, fmt.Sprintf("%s: go 指令须与 go.work 一致（%s）", m.dir, work.Go.Version))
	}
	if work.Toolchain != nil && (m.file.Toolchain == nil || m.file.Toolchain.Name != work.Toolchain.Name) {
		out = append(out, fmt.Sprintf("%s: toolchain 须与 go.work 一致（%s）", m.dir, work.Toolchain.Name))
	}
	return out
}

// checkMochi 要求在工作区与 GOWORK=off 下均使用同一份源码。版本限定替换可能在 MVS 升级后失效。
func checkMochi(m module) []string {
	replaced := false
	for _, rep := range m.file.Replace {
		if rep.Old.Path != mochiModule {
			continue
		}
		dir := filepath.ToSlash(filepath.Join(m.dir, rep.New.Path))
		if rep.Old.Version != "" || rep.New.Version != "" || filepath.IsAbs(rep.New.Path) || dir != mochiDir {
			return []string{fmt.Sprintf("%s: %s 须无版本限定地 replace 到相对路径 %s", m.dir, mochiModule, mochiDir)}
		}
		replaced = true
	}
	for _, req := range m.file.Require {
		if req.Mod.Path == mochiModule && !replaced {
			return []string{fmt.Sprintf("%s: %s 缺少指向 %s 的 replace", m.dir, mochiModule, mochiDir)}
		}
	}
	return nil
}

// checkDeps 校验本地模块依赖是否符合依赖矩阵，且均有正确的 replace。
func checkDeps(m module, r *rule, byPath map[string]string) []string {
	var out []string
	replaces := map[string]string{}
	for _, rep := range m.file.Replace {
		replaces[rep.Old.Path] = filepath.ToSlash(filepath.Clean(filepath.Join(m.dir, rep.New.Path)))
	}
	for _, req := range m.file.Require {
		depDir, local := byPath[req.Mod.Path]
		if !local {
			if strings.HasPrefix(req.Mod.Path, moduleRoot+"/") {
				out = append(out, fmt.Sprintf("%s: 依赖了未加入工作区的本地模块 %s", m.dir, req.Mod.Path))
			}
			continue
		}
		if !r.allowed(depDir) {
			out = append(out, fmt.Sprintf("%s（%s 类）: 不允许依赖本地模块 %s", m.dir, r.name, depDir))
		}
		if got, ok := replaces[req.Mod.Path]; !ok || got != depDir {
			out = append(out, fmt.Sprintf("%s: 本地依赖 %s 缺少 replace 或路径错误（应指向 %s）", m.dir, req.Mod.Path, depDir))
		}
	}
	return out
}

func findRule(dir string) *rule {
	for i := range rules {
		if rules[i].match(dir) {
			return &rules[i]
		}
	}
	return nil
}

func readWork(root string) (*modfile.WorkFile, error) {
	name := filepath.Join(root, "go.work")
	data, err := os.ReadFile(filepath.Clean(name))
	if err != nil {
		return nil, fmt.Errorf("读取 go.work: %w", err)
	}
	wf, err := modfile.ParseWork(name, data, nil)
	if err != nil {
		return nil, fmt.Errorf("解析 go.work: %w", err)
	}
	if len(wf.Use) == 0 {
		return nil, errors.New("go.work 未声明任何模块")
	}
	return wf, nil
}

func readMod(name string) (*modfile.File, error) {
	data, err := os.ReadFile(filepath.Clean(name))
	if err != nil {
		return nil, fmt.Errorf("读取 %s: %w", name, err)
	}
	mf, err := modfile.Parse(name, data, nil)
	if err != nil {
		return nil, fmt.Errorf("解析 %s: %w", name, err)
	}
	return mf, nil
}
