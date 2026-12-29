//go:build integration

package connector_test

import (
	"context"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	tcwait "github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// 六个进程仅监听一次性容器内的回环地址。共用宿主机时钟，只能观测采样时差。
const startLeaseCluster = `
trap 'exit 0' TERM
for port in 7000 7001 7002 7003 7004 7005; do
    dir="/data/$port"
    mkdir "$dir"
    valkey-server --bind 127.0.0.1 --port "$port" --dir "$dir" --pidfile "$dir/pid" \
        --cluster-enabled yes --cluster-node-timeout 3000 --repl-diskless-sync-delay 0 \
        --appendonly yes --appendfsync always &
done
wait`

// TestLeaseReplicaLoss 验证 ADR-0072 的存储前提。即使本地持久化，异步复制仍会丢失已确认的墓碑。
func TestLeaseReplicaLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const ready = `for port in 7000 7001 7002 7003 7004 7005; do
    test "$(valkey-cli -p "$port" ping)" = PONG
done`
	ctr, err := testcontainers.Run(ctx, testutil.ValkeyImage,
		testcontainers.WithEntrypoint("sh"), testcontainers.WithCmd("-ec", startLeaseCluster),
		testcontainers.WithWaitStrategy(tcwait.ForExec([]string{"sh", "-ec", ready})))
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	run := func(script string, args ...string) string {
		t.Helper()
		cmd := append([]string{"sh", "-ec", script, "lease"}, args...)
		code, output, err := ctr.Exec(ctx, cmd, tcexec.Multiplexed())
		require.NoError(t, err)
		out, err := io.ReadAll(output)
		require.NoError(t, err)
		require.Zero(t, code, "%s", out)
		return strings.TrimSpace(string(out))
	}
	require.Contains(t, run(`valkey-cli --cluster create --cluster-yes --cluster-replicas 1 \
    127.0.0.1:7000 127.0.0.1:7001 127.0.0.1:7002 127.0.0.1:7003 127.0.0.1:7004 127.0.0.1:7005`), "16384 slots covered")
	waitReady := func(script string, args ...string) {
		t.Helper()
		cmd := append([]string{"sh", "-ec", script, "lease"}, args...)
		require.NoError(t, tcwait.ForExec(cmd).WithStartupTimeout(30*time.Second).WaitUntilReady(ctx, ctr))
	}
	waitReady(`valkey-cli -p 7000 cluster info | grep -q 'cluster_state:ok'
valkey-cli -p 7000 info replication | grep -q 'state=online'`)
	replica := run(`valkey-cli -p 7000 cluster replicas "$(valkey-cli -p 7000 cluster myid)" |
    awk -F'[:@]' '{print $2}'`)
	require.Regexp(t, "^700[345]$", replica)
	// 两个键都归属 7000。先验证已复制的对照项，再阻断复制，避免把冷副本误判为丢写。
	require.Equal(t, "OK", run("valkey-cli -p 7000 set iot:node:writer reaped EX 86400"))
	waitReady(`printf 'readonly\nget iot:node:writer\n' | valkey-cli -p "$1" | grep -qx reaped`, replica)
	leaseClock(t, run, "7000")
	require.Equal(t, "1", run(`kill -STOP "$(cat "/data/$1/pid")"
valkey-cli -p 7000 client kill type replica`, replica))
	require.Equal(t, "OK", run("valkey-cli -p 7000 set iot:node:connector-a reaped EX 86400"))
	require.Equal(t, "reaped", run("valkey-cli -p 7000 get iot:node:connector-a"))
	run(`kill -KILL "$(cat /data/7000/pid)"
kill -CONT "$(cat "/data/$1/pid")"`, replica)
	waitReady(`valkey-cli -p "$1" info replication | grep -q 'role:master'
valkey-cli -p "$1" cluster info | grep -q 'cluster_state:ok'`, replica)
	leaseClock(t, run, replica)
	require.Equal(t, "reaped", run(`valkey-cli -p "$1" get iot:node:writer`, replica))
	require.Equal(t, "0", run(`valkey-cli -p "$1" exists iot:node:connector-a`, replica))
}

func leaseClock(t *testing.T, run func(string, ...string) string, lease string) {
	t.Helper()
	const sample = `for port in "$1" 7001 7002 "$1"; do valkey-cli -p "$port" time; done`
	values := strings.Fields(run(sample, lease))
	require.Len(t, values, 8)
	var stamps [4]time.Time
	for i := range stamps {
		sec, err := strconv.ParseInt(values[2*i], 10, 64)
		require.NoError(t, err)
		us, err := strconv.ParseInt(values[2*i+1], 10, 64)
		require.NoError(t, err)
		stamps[i] = time.Unix(sec, us*1000)
	}
	for i, other := range stamps[1:3] {
		t.Logf("分片 %d 减租约分片 %s 的时差区间 [%s, %s]", 7001+i, lease,
			other.Sub(stamps[3]), other.Sub(stamps[0]))
	}
}
