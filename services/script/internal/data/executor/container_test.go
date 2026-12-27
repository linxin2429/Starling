//go:build integration

package executor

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

// 外层测试保留 -race。只有在与发布环境相同的受限容器中运行的向量使用静态非 race 程序。
func TestWorkerContainer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	exe := filepath.Join(t.TempDir(), "script-vectors")
	cmd := exec.CommandContext(ctx, "go", "test", "-c", "-tags=scriptvectors", "-o", exe, ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	b, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", b)
	require.NoError(t, os.Chmod(exe, 0o555))
	ctr, err := testcontainers.Run(ctx, testutil.ServiceRuntimeImage,
		testcontainers.WithEntrypoint("/script-vectors"),
		testcontainers.WithCmd("-test.run=^TestSandboxVectors$", "-test.v", "-test.timeout=4m"),
		testcontainers.WithEnv(map[string]string{"GOMEMLIMIT": "640MiB", "GOMAXPROCS": "2"}),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "65532:65532" }),
		testcontainers.WithHostConfigModifier(func(c *container.HostConfig) {
			c.Binds = []string{exe + ":/script-vectors:ro"}
			c.ReadonlyRootfs = true
			c.CapDrop = []string{"ALL"}
			c.SecurityOpt = []string{"no-new-privileges"}
			c.CpusetCpus = os.Getenv("IOT_TEST_SCRIPT_CPUSET")
			c.NanoCPUs = 2_000_000_000
			c.Memory = 2 << 30
			c.MemorySwap = c.Memory
		}),
		testcontainers.WithWaitStrategyAndDeadline(4*time.Minute, wait.ForExit().WithExitTimeout(4*time.Minute)))
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	logs, err := ctr.Logs(ctx)
	require.NoError(t, err)
	out, err := io.ReadAll(logs)
	require.NoError(t, err)
	require.NoError(t, logs.Close())
	t.Logf("容器内向量执行记录\n%s", out)
	state, err := ctr.State(ctx)
	require.NoError(t, err)
	require.False(t, state.OOMKilled)
	require.Equal(t, 0, state.ExitCode)
	require.Contains(t, string(out), "--- PASS: TestSandboxVectors")
}
