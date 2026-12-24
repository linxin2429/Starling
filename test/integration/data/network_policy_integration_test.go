//go:build integration && e2e

package data_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 只使用显式指定的独立配置与测试上下文，不允许回退到当前集群。
type cluster struct {
	config, name, cache string
}

func isolatedCluster(t *testing.T) cluster {
	t.Helper()
	c := cluster{
		config: os.Getenv("IOT_DA9_KUBECONFIG"),
		name:   os.Getenv("IOT_DA9_KUBE_CONTEXT"),
		cache:  t.TempDir(),
	}
	require.True(t, filepath.IsAbs(c.config), "IOT_DA9_KUBECONFIG 须为一次性测试集群的独立配置绝对路径")
	require.FileExists(t, c.config)
	require.NotEmpty(t, strings.TrimSpace(c.name), "IOT_DA9_KUBE_CONTEXT 须显式指定一次性测试集群的上下文")
	return c
}

func (c cluster) run(ctx context.Context, body []byte, args ...string) (string, error) {
	flags := make([]string, 0, 7+len(args))
	flags = append(flags, "--kubeconfig", c.config, "--context", c.name, "--cache-dir", c.cache, "--request-timeout=125s")
	cmd := exec.CommandContext(ctx, "kubectl", append(flags, args...)...)
	cmd.Stdin = bytes.NewReader(body)
	out, err := cmd.Output()
	if err != nil {
		var failure string
		if e, ok := errors.AsType[*exec.ExitError](err); ok {
			failure = string(e.Stderr)
		}
		return "", fmt.Errorf("kubectl %s: %w %s", args[0], err, failure)
	}
	return strings.TrimSpace(string(out)), nil
}

// 仅清理本次 create 成功且 UID 未变更的临时命名空间。清理错误导致测试失败。
func (c cluster) newNamespace(t *testing.T, ns string) {
	t.Helper()
	const uidPath = "jsonpath={.metadata.uid}"
	uid, err := c.run(t.Context(), nil, "create", "namespace", ns, "-o", uidPath)
	require.NoError(t, err)
	require.NotEmpty(t, uid)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
		defer cancel()
		actual, err := c.run(ctx, nil, "get", "namespace", ns, "-o", uidPath)
		if !assert.NoError(t, err) || !assert.Equal(t, uid, actual, "保留 UID 已变更的命名空间 %s", ns) {
			return
		}
		_, err = c.run(ctx, nil, "delete", "namespace", ns, "--wait=true", "--timeout=90s")
		assert.NoError(t, err)
	})
	t.Logf("已创建专用命名空间 %s", ns)
}

func (c cluster) create(t *testing.T, ns string, items []object) {
	t.Helper()
	body, err := json.Marshal(object{"apiVersion": "v1", "kind": "List", "items": items})
	require.NoError(t, err)
	_, err = c.run(t.Context(), body, "create", "--namespace", ns, "-f", "-")
	require.NoError(t, err)
}

func (c cluster) endpoints(t *testing.T, p networkPlan) map[string]string {
	t.Helper()
	pods := p.pods()
	for _, ns := range []string{p.app, p.db} {
		c.newNamespace(t, ns)
		c.create(t, ns, pods[ns])
	}
	for _, ns := range []string{p.app, p.db} {
		_, err := c.run(t.Context(), nil, "wait", "-n", ns, "--for=condition=Ready", "pod", "--all", "--timeout=120s")
		require.NoError(t, err)
	}
	urls := map[string]string{}
	for _, target := range []string{reader, writer} {
		raw, err := c.run(t.Context(), nil, "get", "-n", p.db, "pod", target, "-o", "jsonpath={.status.podIP}")
		require.NoError(t, err)
		ip, err := netip.ParseAddr(raw)
		require.NoError(t, err)
		urls[target] = "http://" + net.JoinHostPort(ip.String(), strconv.Itoa(adapterPort)) + "/id"
	}
	require.NotEqual(t, urls[reader], urls[writer])
	return urls
}

func (c cluster) check(t *testing.T, clients []client, target, url string, allowed func(client) bool) {
	t.Helper()
	for _, source := range clients {
		want := target
		if !allowed(source) {
			want = "denied"
		}
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			got, err := c.run(ctx, nil, "exec", "-n", source.namespace, source.name, "-c", "probe",
				"--", "sh", "-ec", attempt, "probe", url)
			if assert.NoError(check, err) {
				assert.Equal(check, want, got)
			}
		}, 30*time.Second, 100*time.Millisecond, "%s → %s，期望 %s", source.name, target, want)
	}
}

// TestNetworkPolicy 在有 NetworkPolicy 执行能力的一次性测试集群运行。
// 先验证读端入站和应用出站，再加载写端入站，防止两个方向的策略掩盖彼此的缺失。
func TestNetworkPolicy(t *testing.T) {
	c := isolatedCluster(t)
	p := plan(t)
	urls := c.endpoints(t, p)
	all := func(client) bool { return true }
	read := func(source client) bool { return source.name == "data-api" }
	write := func(source client) bool { return source.name == "data-writer" || source.name == job }
	t.Log("无策略时逐一验证所有客户端能访问两个端点")
	c.check(t, p.clients, reader, urls[reader], all)
	c.check(t, p.clients, writer, urls[writer], all)
	t.Log("只发布读端入站策略，专用端点只接受目标命名空间和 release 的 data-api")
	c.create(t, p.db, p.readerIngress)
	c.check(t, p.clients, reader, urls[reader], read)
	t.Log("加入应用与受控 Job 的出站策略，验证 data-api 无法访问写端")
	c.create(t, p.app, p.outbound)
	c.check(t, p.clients, writer, urls[writer], func(source client) bool {
		selected := source.namespace == p.app && source.labels[appInstance] == "da9" && source.labels[appRole] == "serve"
		return !selected || source.name == "data-writer"
	})
	t.Log("加入写端入站策略，验证写端只接受 data-writer 和临时授权 Job，读端仍只接受 data-api")
	c.create(t, p.db, p.writerIngress)
	c.check(t, p.clients, writer, urls[writer], write)
	c.check(t, p.clients, reader, urls[reader], read)
}
