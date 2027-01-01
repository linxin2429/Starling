//go:build integration

package registry

import (
	"io"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/connector/conf"
)

// 同一容器内运行一个分片的主从，使用例可以暂停从库、终止主库并由从库接管。
const startShard = `
trap 'exit 0' TERM
for port in 7000 7001; do
    mkdir "/data/$port"
    valkey-server --bind 0.0.0.0 --protected-mode no --port "$port" --dir "/data/$port" --pidfile "/data/$port/pid" \
        --cluster-enabled yes --repl-diskless-sync-delay 0 --appendonly yes --appendfsync always &
done
wait`

type shard struct {
	ctr      *testcontainers.DockerContainer
	password string
}

func openShard(t *testing.T) shard {
	t.Helper()
	ctx := t.Context()
	ctr, err := testcontainers.Run(ctx, testutil.ValkeyImage, testcontainers.WithExposedPorts("7000/tcp", "7001/tcp"),
		testcontainers.WithEntrypoint("sh"), testcontainers.WithCmd("-ec", startShard),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("7000/tcp"), wait.ForListeningPort("7001/tcp")))
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	s := shard{ctr, idgen.NewString()}
	for _, port := range []string{"7000", "7001"} {
		admin := redis.NewClient(&redis.Options{Addr: s.addr(t, port)})
		grantConnector(t, admin, s.password)
		require.NoError(t, admin.Close())
	}
	s.run(t, `valkey-cli -p 7000 cluster addslotsrange 0 16383
valkey-cli -p 7001 cluster meet 127.0.0.1 7000`)
	s.wait(t, `valkey-cli -p 7001 cluster replicate "$(valkey-cli -p 7000 cluster myid)" | grep -qx OK`)
	s.waitReplica(t)
	return s
}

func (s shard) addr(t *testing.T, port string) string {
	t.Helper()
	addr, err := s.ctr.PortEndpoint(t.Context(), port+"/tcp", "")
	require.NoError(t, err)
	return addr
}

func (s shard) run(t *testing.T, script string) {
	t.Helper()
	code, output, err := s.ctr.Exec(t.Context(), []string{"sh", "-ec", script}, tcexec.Multiplexed())
	require.NoError(t, err)
	out, err := io.ReadAll(output)
	require.NoError(t, err)
	require.Zero(t, code, "%s", strings.TrimSpace(string(out)))
}

func (s shard) wait(t *testing.T, script string) {
	t.Helper()
	require.NoError(t, wait.ForExec([]string{"sh", "-ec", script}).WithStartupTimeout(30*time.Second).
		WaitUntilReady(t.Context(), s.ctr))
}

func (s shard) waitReplica(t *testing.T) {
	t.Helper()
	s.wait(t, `valkey-cli -p 7000 cluster info | grep -q 'cluster_state:ok'
valkey-cli -p 7000 info replication | grep -q 'state=online'`)
}

// 暂停从库并断开复制连接，之后写入主库的内容不会留在从库的接收缓冲中。
func (s shard) pauseReplica(t *testing.T) {
	t.Helper()
	s.run(t, `kill -STOP "$(cat /data/7001/pid)"
valkey-cli -p 7000 client kill type replica`)
}

// open 连接指定端口的主库，要求一个从库确认落盘。时限只约束 WAITAOF，不把建连计算在内。
func (s shard) open(t *testing.T, port string, timeout time.Duration) *Registry {
	t.Helper()
	cfg := conf.DefaultConfig().Registry
	cfg.OpTimeout, cfg.WaitReplicas, cfg.WaitAOFTimeout = 5*time.Second, 1, timeout
	client := newRedisWithTimeout(t, endpoint{s.addr(t, port), s.password}, true, nil, 2*cfg.OpTimeout+timeout)
	return New(client, client, cfg, clock.Real())
}

// TestTombstoneFailover 覆盖立碑遇到从库中断和随后的换主。没有得到从库确认的墓碑会丢失，
// 必须报错，已经写在主库上的也一样。得到确认之后换主，旧实例仍不能续租。
func TestTombstoneFailover(t *testing.T) {
	s := openShard(t)
	ctx := t.Context()
	r := s.open(t, "7000", 10*time.Second)
	hasty := s.open(t, "7000", 200*time.Millisecond)
	const confirmed, lost = "confirmed", "lost"
	issued := make(map[string]int64)
	for _, node := range []string{confirmed, lost} {
		var err error
		issued[node], err = r.Renew(ctx, node, time.Now(), 0, 100*time.Millisecond)
		require.NoError(t, err)
		waitMissingLease(t, r, node)
	}

	// 从库仍在线，只是没有确认。第二次换一条连接，遇到上一位领导者留下的墓碑，没有重写就等不到它落盘。
	s.run(t, `kill -STOP "$(cat /data/7001/pid)"`)
	for _, leader := range []*Registry{hasty, s.open(t, "7000", 200*time.Millisecond)} {
		marked, err := leader.Tombstone(ctx, confirmed)
		require.ErrorIs(t, err, ErrDurability)
		require.False(t, marked)
		require.Equal(t, "reaped", r.client.Get(ctx, leaseKey(confirmed)).Val())
	}
	s.run(t, `kill -CONT "$(cat /data/7001/pid)"`)
	s.waitReplica(t)
	marked, err := r.Tombstone(ctx, confirmed)
	require.NoError(t, err)
	require.True(t, marked)

	s.pauseReplica(t)
	_, err = hasty.Tombstone(ctx, lost)
	require.ErrorIs(t, err, ErrDurability)
	s.run(t, `kill -KILL "$(cat /data/7000/pid)"
kill -CONT "$(cat /data/7001/pid)"`)
	s.wait(t, `valkey-cli -p 7001 cluster failover takeover | grep -qx OK`)
	s.wait(t, `valkey-cli -p 7001 info replication | grep -q 'role:master'
valkey-cli -p 7001 cluster info | grep -q 'cluster_state:ok'`)

	after := s.open(t, "7001", 10*time.Second)
	renewed, err := after.Renew(ctx, confirmed, time.Now(), issued[confirmed], 15*time.Second)
	require.NoError(t, err)
	require.Zero(t, renewed)
	renewed, err = after.Renew(ctx, lost, time.Now(), issued[lost], 15*time.Second)
	require.NoError(t, err)
	require.Positive(t, renewed, "未确认的墓碑已随原主库丢失")
}
