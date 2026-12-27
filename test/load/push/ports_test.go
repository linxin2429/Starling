package push

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// 模拟 ss 输出，验证端口检查不受 CI 主机实际占用情况影响。
func TestShellPorts(t *testing.T) {
	const source = `
set -eu
source ports.sh
configure_push_ports
printf '%s\n' "${push_ports[*]}"
ss() {
	printf 'LISTEN 0 4096 %s *:*\n' "${occupied:-127.0.0.1:10}"
}
check_push_ports "${push_ports[@]}"
`
	run := func(env ...string) (string, error) {
		cmd := exec.CommandContext(t.Context(), "bash", "-c", source)
		cmd.Env = append([]string{"IOT_PUSH_CASES=rolling blackhole"}, env...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	out, err := run()
	require.NoError(t, err)
	require.Equal(t, "18083 19096 18084 19097 18085 19098 18474 18475\n", out)
	current := []string{
		"IOT_LOAD_PUSH_HTTP_PORT=24479", "IOT_LOAD_PUSH_ADMIN_PORT=24482",
		"IOT_LOAD_TOXIPROXY_PORT=24485", "IOT_LOAD_TOXIPROXY_PROXY_PORT=24486",
	}
	out, err = run(current...)
	require.NoError(t, err)
	require.Equal(t, "24479 24482 24480 24483 24481 24484 24485 24486\n", out)
	for n := 24479; n <= 24486; n++ {
		out, err = run(append(current, fmt.Sprintf("occupied=0.0.0.0:%d", n))...)
		require.Error(t, err)
		require.Contains(t, out, "已占用")
	}
	for _, override := range []string{
		"IOT_LOAD_PUSH_ADMIN_PORT=65534", "IOT_LOAD_TOXIPROXY_PORT=65535",
		"IOT_LOAD_PUSH_HTTP_PORT=18475", "IOT_LOAD_PUSH_HTTP_PORT=08", "IOT_LOAD_PUSH_HTTP_PORT=3+4",
	} {
		_, err = run(override)
		require.Error(t, err, override)
	}
}

func TestRefuseConflictingProjectBeforeStop(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "test", "load", "push")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	body, err := os.ReadFile("ports.sh")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ports.sh"), body, 0o600))
	marker := filepath.Join(root, "tmp", "load")
	require.NoError(t, os.MkdirAll(marker, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(marker, "project"), []byte("starling-load-check"), 0o600))
	// 子进程只允许访问这两个桩程序，故障路径不能对真实 Docker 发起请求。
	const docker = `#!/bin/sh
case $1 in
  ps) printf '%064d\n' 1 ;;
  inspect) echo "$PWD/deploy/compose" ;;
  port) echo "127.0.0.1:18083" ;;
  *) echo "$1" >unexpected; exit 1 ;;
esac
`
	const ss = `#!/bin/sh
echo 'LISTEN 0 128 127.0.0.1:18083 *:*'
echo 'LISTEN 0 128 127.0.0.1:24481 *:*'
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "docker"), []byte(docker), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "ss"), []byte(ss), 0o700))
	cmd := exec.CommandContext(t.Context(), "bash", "run.sh", "rolling")
	cmd.Env = []string{
		"PATH=" + root, "IOT_TEST_SUITE=load", "IOT_LOAD_PROJECT=starling-load-check",
		"IOT_DAILY_PROJECT=starling-daily", "IOT_LOAD_ROOT=" + root, "IOT_LOAD_PUSH_HTTP_PORT=24479",
	}
	out, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(out), "24481 已占用")
	require.NoFileExists(t, filepath.Join(root, "unexpected"))
}

// docker stop 返回时，--rm 的旧副本可能还没有删除。同名副本须等删除完成后再启动。
func TestStartWaitsForRemoval(t *testing.T) {
	const docker = `#!/bin/bash
case $1 in
  ps) read -r left <pending; ((left == 0)) || { echo $((left - 1)) >pending; printf '%064d\n' 1; } ;;
  compose) echo started >>calls ;;
  inspect) echo "true 7" ;;
esac
`
	root := t.TempDir()
	dir := filepath.Join(root, "test", "load", "push")
	marker := filepath.Join(root, "tmp", "load")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.MkdirAll(marker, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(marker, "project"), []byte("starling-load-check"), 0o600))
	for _, name := range []string{"instance.sh", "ports.sh"} {
		body, err := os.ReadFile(name)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), body, 0o600))
	}
	for name, body := range map[string]string{
		"docker": docker, "ss": "#!/bin/bash\n", "curl": "#!/bin/bash\n", "sleep": "#!/bin/bash\n",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(body), 0o700))
	}
	start := func(pending string) (string, error) {
		require.NoError(t, os.WriteFile(filepath.Join(root, "pending"), []byte(pending+"\n"), 0o600))
		cmd := exec.CommandContext(t.Context(), "bash", filepath.Join(dir, "instance.sh"), "start", "0")
		cmd.Env = []string{
			"PATH=" + root, "IOT_TEST_SUITE=load", "IOT_LOAD_PROJECT=starling-load-check", "IOT_PUSH_RUN=7",
			"IOT_DAILY_PROJECT=starling-daily", "IOT_LOAD_ROOT=" + root, "IOT_LOAD_GATEWAY=127.0.0.1",
		}
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	out, err := start("1000")
	require.Error(t, err)
	require.Contains(t, out, "仍然存在")
	require.NoFileExists(t, filepath.Join(root, "calls"))
	out, err = start("3")
	require.NoError(t, err, out)
	require.FileExists(t, filepath.Join(root, "calls"))
}
