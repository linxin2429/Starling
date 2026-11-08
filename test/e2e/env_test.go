//go:build e2e

package e2e

import (
	"os"
	"strings"
	"testing"
)

// env 读取 IOT_E2E_ 前缀的环境变量。
func env(name string) string { return os.Getenv("IOT_E2E_" + name) }

// requireEnv 读取必需的环境变量，缺失时跳过整个用例（TEST-46：未配置环境时跳过而不是失败）。
func requireEnv(t *testing.T, names ...string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(names))
	for _, n := range names {
		v := env(n)
		if v == "" {
			t.Skipf("未设置 IOT_E2E_%s，跳过（请先 make up，再用 make e2e 运行）", n)
		}
		out[n] = v
	}
	return out
}

// splitList 解析逗号分隔的列表，忽略空项。
func splitList(s string) []string {
	var out []string
	for item := range strings.SplitSeq(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}
