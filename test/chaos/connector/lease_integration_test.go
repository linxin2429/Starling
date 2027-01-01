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

// TestLeaseReplicaLoss 验证立碑依赖的存储行为。只在主库落盘的墓碑会随自动换主丢失，
// WAITAOF 报出这一情形。经从库确认的墓碑在新主上仍然存在。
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
	// 两个键都归属 7000。先确认对照项已在从库落盘，再阻断复制，避免把冷副本误判为丢写。
	// 写入和 WAITAOF 须在同一条连接上发送，返回值依次为写入结果、主库与从库的确认数。
	const mark = `printf 'set %s reaped EX 86400\nwaitaof 1 1 %s\n' "$1" "$2" | valkey-cli -p 7000`
	require.Equal(t, []string{"OK", "1", "1"}, strings.Fields(run(mark, "iot:node:writer", "20000")))
	leaseClock(t, run, "7000")
	require.Equal(t, "1", run(`kill -STOP "$(cat "/data/$1/pid")"
valkey-cli -p 7000 client kill type replica`, replica))
	require.Equal(t, []string{"OK", "1", "0"}, strings.Fields(run(mark, "iot:node:connector-a", "500")))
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
