//go:build integration

// Package data_test 在独立容器和一次性集群中验证 DA-9 的读写网络隔离。
package data_test

import (
	"io"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/testutil"
)

const listen = `printf '%s' "$(hostname)" > /www/id; exec httpd -f -p 6041 -h /www`

// 只有 TCP 层的拒绝和超时算不可达。kubectl exec、HTTP 错误、服务返回异常或缺少命令均会失败。
const attempt = `if reply=$(wget -Y off -T 2 -O /www/result "$1" 2>&1); then
  cat /www/result
else
  case "$reply" in
    *"timed out"*|*"Connection refused"*|*"No route to host"*) printf denied;;
    *"Network unreachable"*|*"Host is unreachable"*|*"Network is unreachable"*) printf denied;;
    *) printf '%s\n' "$reply" >&2; exit 1;;
  esac
fi`

// TestNetworkProbe 只使用回环网络。在与集群相同的镜像和权限下校验探针的判定，避免把 HTTP 故障当成网络拒绝。
func TestNetworkProbe(t *testing.T) {
	ctx := t.Context()
	const local = "http://127.0.0.1:"
	ctr, err := testcontainers.Run(ctx, testutil.BusyBoxImage,
		testcontainers.WithCmd("sh", "-ec", listen),
		testcontainers.WithConfigModifier(func(cfg *container.Config) {
			cfg.User = "65532:65532"
			cfg.Hostname = "network-probe"
		}),
		testcontainers.WithHostConfigModifier(func(cfg *container.HostConfig) {
			cfg.NetworkMode = "none"
			cfg.ReadonlyRootfs = true
			cfg.CapDrop = []string{"ALL"}
			cfg.SecurityOpt = []string{"no-new-privileges=true"}
			cfg.Tmpfs = map[string]string{"/www": "rw,nosuid,nodev,size=64k,uid=65532,gid=65532"}
		}),
		testcontainers.WithWaitStrategy(wait.ForExec([]string{"wget", "-qO-", local + "6041/id"}).WithStartupTimeout(15*time.Second)))
	if ctr != nil {
		t.Cleanup(func() { assert.NoError(t, testcontainers.TerminateContainer(ctr)) })
	}
	require.NoError(t, err)
	for _, tc := range []struct {
		name, url, reply string
		failed           bool
	}{
		{"正向", local + "6041/id", "network-probe", false},
		{"拒绝", local + "6042/id", "denied", false},
		{"HTTP故障", local + "6041/missing", "", true},
		{"故障后重试", local + "6041/id", "network-probe", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, reader, err := ctr.Exec(t.Context(), []string{"sh", "-ec", attempt, "probe", tc.url}, tcexec.Multiplexed())
			require.NoError(t, err)
			body, err := io.ReadAll(io.LimitReader(reader, 4096))
			require.NoError(t, err)
			if tc.failed {
				require.NotZero(t, code)
				require.NotEqual(t, "denied", string(body))
				return
			}
			require.Zero(t, code, "%s", body)
			require.Equal(t, tc.reply, string(body))
		})
	}
}
