package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const header = "go 1.27.0\n\ntoolchain go1.27.3\n"

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func modFile(dir string, deps ...string) string {
	var b strings.Builder
	b.WriteString("module " + moduleRoot + "/" + dir + "\n\n" + header)
	for _, d := range deps {
		b.WriteString("\nrequire " + moduleRoot + "/" + d + " v0.0.0-00010101000000-000000000000\n")
		rel, _ := filepath.Rel(dir, d)
		b.WriteString("replace " + moduleRoot + "/" + d + " => " + rel + "\n")
	}
	return b.String()
}

func workspace(t *testing.T, mods map[string]string) string {
	t.Helper()
	root := t.TempDir()
	var use strings.Builder
	use.WriteString(header + "\nuse (\n")
	for dir, content := range mods {
		use.WriteString("\t./" + dir + "\n")
		writeFile(t, root, filepath.Join(dir, "go.mod"), content)
	}
	use.WriteString(")\n")
	writeFile(t, root, "go.work", use.String())
	return root
}

func TestValidWorkspace(t *testing.T) {
	root := workspace(t, map[string]string{
		"api":             modFile("api"),
		"pkg":             modFile("pkg", "api"),
		"protocol":        modFile("protocol"),
		"sdk/device-go":   modFile("sdk/device-go", "protocol"),
		"services/device": modFile("services/device", "api", "pkg", "protocol"),
		"apps/allinone":   modFile("apps/allinone", "api", "pkg", "services/device"),
		"apps/simulator":  modFile("apps/simulator", "protocol", "sdk/device-go"),
		"test":            modFile("test", "services/device", "pkg"),
	})
	violations, err := check(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(violations) != 0 {
		t.Fatalf("期望无违例，实际：%v", violations)
	}
}

func TestViolations(t *testing.T) {
	badReplace := "module " + moduleRoot + "/services/b\n\n" + header +
		"\nrequire " + moduleRoot + "/pkg v0.0.0-00010101000000-000000000000\n"
	root := workspace(t, map[string]string{
		"api":        modFile("api"),
		"pkg":        modFile("pkg", "api"),
		"protocol":   modFile("protocol", "pkg"),          // protocol 不得依赖本地模块
		"services/a": modFile("services/a", "services/c"), // 服务不得依赖其他服务
		"services/b": badReplace,                          // 缺少 replace
		"services/c": "module " + moduleRoot + "/services/c\n\ngo 1.26.0\n",
		"misc":       modFile("misc"), // 未登记的模块
	})
	violations, err := check(root)
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(violations, "\n")
	for _, want := range []string{
		"protocol（protocol 类）: 不允许依赖本地模块 pkg",
		"services/a（services 类）: 不允许依赖本地模块 services/c",
		"services/b: 本地依赖 " + moduleRoot + "/pkg 缺少 replace",
		"services/c: go 指令须与 go.work 一致",
		"services/c: toolchain 须与 go.work 一致",
		"misc: 未在依赖矩阵中登记",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("缺少违例 %q，实际：\n%s", want, all)
		}
	}
}

func TestToolsAndPathRules(t *testing.T) {
	root := workspace(t, map[string]string{
		"api":   "module " + moduleRoot + "/wrong\n\n" + header,
		"tools": modFile("tools"),
	})
	violations, err := check(root)
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(violations, "\n")
	if !strings.Contains(all, "tools 模块不得加入 go.work") || !strings.Contains(all, "模块路径应为") {
		t.Fatalf("违例不完整：\n%s", all)
	}
}

func TestReadErrors(t *testing.T) {
	if _, err := check(t.TempDir()); err == nil {
		t.Error("缺少 go.work 应报错")
	}
	root := t.TempDir()
	writeFile(t, root, "go.work", header)
	if _, err := check(root); err == nil {
		t.Error("空工作区应报错")
	}
	writeFile(t, root, "go.work", header+"\nuse ./missing\n")
	if _, err := check(root); err == nil {
		t.Error("缺少模块 go.mod 应报错")
	}
	writeFile(t, root, "go.work", "garbage(")
	if _, err := check(root); err == nil {
		t.Error("go.work 语法错误应报错")
	}
	writeFile(t, root, "go.work", header+"\nuse ./m\n")
	writeFile(t, root, "m/go.mod", "garbage(")
	if _, err := check(root); err == nil {
		t.Error("go.mod 语法错误应报错")
	}
}

func TestMochiFork(t *testing.T) {
	const valid = "\nreplace " + mochiModule + " => ../" + mochiDir + "\n"
	for _, tt := range []struct {
		name, replace, want string
	}{
		{"使用本地替换", valid, ""},
		{"缺少替换", "", "缺少指向"},
		{"相对路径错误", "\nreplace " + mochiModule + " => ./third_party/mochi-mqtt\n", "相对路径"},
		{"指向远程模块", "\nreplace " + mochiModule + " => github.com/example/server/v2 v2.7.9\n", "相对路径"},
		{"版本限定可能在工作区失效", "\nreplace " + mochiModule + " v2.7.9 => ../" + mochiDir + "\n", "无版本限定"},
		{"额外替换绕过", valid + "replace " + mochiModule + " v2.7.9 => ../elsewhere\n", "无版本限定"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := workspace(t, map[string]string{
				"test": modFile("test") + "\nrequire " + mochiModule + " v2.7.9\n" + tt.replace,
				"services/connector": modFile("services/connector") + "\nrequire " + mochiModule +
					" v2.7.9\nreplace " + mochiModule + " => ../../" + mochiDir + "\n",
			})
			violations, err := check(root)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want == "" && len(violations) == 0 {
				return
			}
			if tt.want == "" || len(violations) != 1 || !strings.Contains(violations[0], tt.want) ||
				!strings.HasPrefix(violations[0], "test:") {
				t.Fatalf("期望 test 的 %q，实际 %v", tt.want, violations)
			}
		})
	}
}

func TestMochiOutsideWorkspace(t *testing.T) {
	root := workspace(t, map[string]string{"test": modFile("test")})
	writeFile(t, root, "go.work", header+"\nuse ./test\nuse ./"+mochiDir+"\nreplace "+mochiModule+" => ./other\n")
	violations, err := check(root)
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(violations, "\n")
	if !strings.Contains(all, "不得覆盖 mochi fork") || !strings.Contains(all, "第三方 fork，不得加入 go.work") {
		t.Fatalf("违例不完整：%v", violations)
	}
}
