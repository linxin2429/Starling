//go:build integration && linux

package send

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// TestHTTPSInClosedNetwork 在独立无外网路由的容器中给回环接口附加两个测试地址。
// 暂存目录与 TLS 信任根随容器销毁，宿主不配置地址，也不放宽生产出口策略。
func TestHTTPSInClosedNetwork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	exe := filepath.Join(t.TempDir(), "sink-https")
	cmd := exec.CommandContext(ctx, "go", "test", "-c", "-tags=sinkvectors", "-o", exe, ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	const boot = `set -eu
test "$(ls /sys/class/net)" = lo
ip addr add 64.6.9.92/32 dev lo
ip addr add 64.6.9.93/32 dev lo
exec /sink-https -test.run '^TestIsolatedDelivery$' -test.v -test.timeout=60s`
	ctr, err := testcontainers.Run(ctx, testutil.BusyBoxImage,
		testcontainers.WithEntrypoint("/bin/sh", "-ec"),
		testcontainers.WithCmd(boot),
		testcontainers.WithEnv(map[string]string{"TMPDIR": "/work/tmp", "GOMAXPROCS": "2", "GOMEMLIMIT": "256MiB"}),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath: exe, ContainerFilePath: "/sink-https", FileMode: 0o555,
		}),
		testcontainers.WithHostConfigModifier(func(c *container.HostConfig) {
			c.NetworkMode = "none"
			c.CapDrop = []string{"ALL"}
			c.CapAdd = []string{"NET_ADMIN", "NET_BIND_SERVICE"}
			// testcontainers 创建钩子需要在启动前把测试二进制复制至临时根文件系统。
			c.Tmpfs = map[string]string{"/work/tmp": "rw,nosuid,nodev,noexec,size=2m"}
			c.SecurityOpt = []string{"no-new-privileges"}
		}),
		testcontainers.WithWaitStrategyAndDeadline(90*time.Second, wait.ForExit().WithExitTimeout(90*time.Second)))
	if ctr != nil {
		testcontainers.CleanupContainer(t, ctr)
	}
	require.NoError(t, err)
	logs, err := ctr.Logs(ctx)
	require.NoError(t, err)
	report, err := io.ReadAll(io.LimitReader(logs, 32<<10))
	require.NoError(t, err)
	require.NoError(t, logs.Close())
	state, err := ctr.State(ctx)
	require.NoError(t, err)
	require.Zero(t, state.ExitCode, "%s", report)
	require.Contains(t, string(report), "--- PASS: TestIsolatedDelivery")
	t.Logf("隔离验证记录\n%s", report)
}
