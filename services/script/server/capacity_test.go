//go:build integration

package server

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// BenchmarkReplica 在不同核数的真实容器中测单副本。用 -benchtime=1x 运行一轮，每轮含多段定时负载。
func BenchmarkReplica(b *testing.B) {
	exe := buildReplica(b)
	for _, cores := range []int{2, 4} {
		b.Run(strconv.Itoa(cores), func(b *testing.B) {
			for b.Loop() {
				out := measureReplica(b, exe, replicaSpec{name: "TestReplicaProfile", cores: cores, timeout: 2 * time.Minute})
				b.Logf("CPU=%d，内存 2 GiB\n%s", cores, out)
			}
		})
	}
}

func buildReplica(t testing.TB) string {
	t.Helper()
	exe := filepath.Join(t.TempDir(), "script-load")
	cmd := exec.CommandContext(t.Context(), "go", "test", "-c", "-tags=scriptload", "-o", exe, ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.NoError(t, os.Chmod(exe, 0o555))
	return exe
}

type replicaSpec struct {
	name     string
	cores    int
	timeout  time.Duration
	env      map[string]string
	consumer testcontainers.LogConsumer
}

func measureReplica(t testing.TB, exe string, spec replicaSpec) string {
	t.Helper()
	limit := spec.timeout + time.Minute
	ctx, cancel := context.WithTimeout(t.Context(), limit+time.Minute)
	defer cancel()
	opts := []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint("/script-load"),
		testcontainers.WithCmd("-test.run=^"+spec.name+"$", "-test.v", "-test.timeout="+spec.timeout.String()),
		testcontainers.WithEnv(map[string]string{"GOMEMLIMIT": "640MiB", "GOMAXPROCS": strconv.Itoa(spec.cores), "IOT_SCRIPT_LOAD": "1"}),
		testcontainers.WithEnv(spec.env),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "65532:65532" }),
		testcontainers.WithHostConfigModifier(func(c *container.HostConfig) {
			c.Binds = []string{exe + ":/script-load:ro"}
			c.ReadonlyRootfs = true
			c.CapDrop = []string{"ALL"}
			c.SecurityOpt = []string{"no-new-privileges"}
			c.CpusetCpus = os.Getenv("IOT_TEST_SCRIPT_CPUSET")
			c.NanoCPUs = int64(spec.cores) * 1_000_000_000
			c.Memory = 2 << 30
			c.MemorySwap = c.Memory
		}),
		testcontainers.WithWaitStrategyAndDeadline(limit, wait.ForExit().WithPollInterval(time.Second).WithExitTimeout(limit)),
	}
	if spec.consumer != nil {
		opts = append(opts, testcontainers.WithLogConsumers(spec.consumer))
	}
	ctr, err := testcontainers.Run(ctx, testutil.ServiceRuntimeImage, opts...)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	logs, err := ctr.Logs(ctx)
	require.NoError(t, err)
	out, err := io.ReadAll(logs)
	require.NoError(t, err)
	require.NoError(t, logs.Close())
	state, err := ctr.State(ctx)
	require.NoError(t, err)
	require.False(t, state.OOMKilled, "%s", out)
	require.Equal(t, 0, state.ExitCode, "%s", out)
	require.Contains(t, string(out), "--- PASS: "+spec.name)
	return string(out)
}
