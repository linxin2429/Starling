//go:build integration

package session_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcvalkey "github.com/testcontainers/testcontainers-go/modules/valkey"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// 在同一个开启 Cluster 的 Valkey 8 进程中验证槽位分配与只读账号。
var clusterAddr, adminPassword string

func TestMain(m *testing.M) { os.Exit(runCluster(m)) }

func runCluster(m *testing.M) (code int) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	adminPassword = rand.Text()
	ctr, err := tcvalkey.Run(ctx, testutil.ValkeyImage,
		testcontainers.WithCmdArgs("--cluster-enabled", "yes", "--requirepass", adminPassword))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() {
		if err := testcontainers.TerminateContainer(ctr); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}()
	uri, err := ctr.ConnectionString(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	clusterAddr = strings.TrimPrefix(uri, "redis://")
	// 单节点分配所有槽，读写仍由真实 Cluster 检查同槽、ACL 与键类型。
	c := admin()
	err = c.ClusterAddSlotsRange(ctx, 0, cache.SlotCount-1).Err()
	_ = c.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

func admin() *redis.Client {
	return redis.NewClient(&redis.Options{Addr: clusterAddr, Password: adminPassword})
}

func TestSessionSlots(t *testing.T) {
	ctx := t.Context()
	c := admin()
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	key := session.Key(productKey, deviceName)
	s := sample()
	slot := cache.Slot(key)
	for _, k := range []string{
		key, session.EpochKey(productKey, deviceName),
		key + ":wm:" + idgen.Compact(s.TenantID) + ":" + idgen.Compact(s.DeviceID),
		"iot:sess:gen:{" + cache.SlotTag(slot) + "}",
	} {
		actual, err := c.ClusterKeySlot(ctx, k).Result()
		require.NoError(t, err)
		assert.Equal(t, int64(slot), actual, k)
	}

	// 独立使用服务端 CLUSTER KEYSLOT 检查每个标签，避免仅在同一套 CRC 实现中自洽。
	for start := 0; start < cache.SlotCount; start += 512 {
		pipe := c.Pipeline()
		var cmds [512]*redis.IntCmd
		for i := range cmds {
			cmds[i] = pipe.ClusterKeySlot(ctx, "iot:cq:gen:{"+cache.SlotTag(start+i)+"}")
		}
		_, err := pipe.Exec(ctx)
		require.NoError(t, err)
		for i, cmd := range cmds {
			require.Equal(t, int64(start+i), cmd.Val())
		}
	}
}

func TestReadOnlySession(t *testing.T) {
	ctx := t.Context()
	c := admin()
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.Eventually(t, func() bool {
		info, err := c.ClusterInfo(ctx).Result()
		return err == nil && strings.Contains(info, "cluster_state:ok")
	}, 15*time.Second, 50*time.Millisecond)

	const user = "command"
	pw := rand.Text()
	require.NoError(t, c.Do(ctx, "ACL", "SETUSER", user, "reset", "on", ">"+pw,
		"%R~iot:sess:*", "%R~iot:node:*", "+@connection", "+hgetall", "+zrangebyscore", "+hset").Err())
	cfg := cache.DefaultConfig("reader")
	cfg.Addrs = []string{clusterAddr}
	cfg.Username, cfg.Password = user, pw
	view, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, view.Close()) })

	s := sample()
	r := session.NewReaderWithClock(view, clock.NewFake(s.ConnectTime))
	key := session.Key(productKey, deviceName)
	require.NoError(t, c.HSet(ctx, key, session.Encode(s)).Err())
	now := float64(s.ConnectTime.UnixMilli())
	require.NoError(t, c.ZAdd(ctx, session.NodeIndexKey(),
		redis.Z{Member: s.Node, Score: now + 1}, redis.Z{Member: "expired", Score: now}).Err())
	got, err := r.Lookup(ctx, productKey, deviceName)
	require.NoError(t, err)
	assert.Equal(t, s, got)
	nodes, err := r.Nodes(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{s.Node}, nodes)

	known := session.DeviceKey{ProductKey: productKey, DeviceName: deviceName}
	rows, err := r.LookupMany(ctx, []session.DeviceKey{known, {ProductKey: productKey, DeviceName: "pump-0002"}, known})
	require.NoError(t, err)
	assert.Equal(t, []session.Lookup{{Session: s, Found: true}, {}, {Session: s, Found: true}}, rows)
	// 同一只读账号可以同时读网关与子设备。条目损坏时，批次中其他有效会话仍可使用。
	child := session.DeviceKey{ProductKey: "k9SubProd01", DeviceName: "sensor-0042"}
	childKey := session.Key(child.ProductKey, child.DeviceName)
	sub := s
	sub.GatewayID, sub.DeviceID, sub.ProductID, sub.Epoch = s.DeviceID, idgen.New(), idgen.New(), 7
	require.NoError(t, c.HSet(ctx, childKey, session.Encode(sub)).Err())
	rows, err = r.LookupMany(ctx, []session.DeviceKey{known, child})
	require.NoError(t, err)
	assert.Equal(t, []session.Lookup{{Session: s, Found: true}, {Session: sub, Found: true}}, rows)
	require.NoError(t, c.HSet(ctx, childKey, "conn", "k9SubProd01.sensor-0042#7").Err())
	rows, err = r.LookupMany(ctx, []session.DeviceKey{known, child})
	require.ErrorIs(t, err, session.ErrInvalidSession)
	require.Len(t, rows, 2)
	assert.Equal(t, session.Lookup{Session: s, Found: true}, rows[0])
	assert.ErrorIs(t, rows[1].Err, session.ErrInvalidSession)
	assert.False(t, rows[1].Found)
	assert.EqualValues(t, 1, c.Exists(ctx, childKey).Val())
	err = view.HSet(ctx, key, "rev", "6").Err()
	assert.True(t, redis.HasErrorPrefix(err, "NOPERM"), "会话写权限不应授予读取方")
	err = view.HGetAll(ctx, "iot:cq:other").Err()
	assert.True(t, redis.HasErrorPrefix(err, "NOPERM"), "禁止跨前缀读取")
}
