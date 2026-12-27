//go:build integration

package latest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/valkey"
	"golang.org/x/sync/errgroup"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// 集群仍由服务端校验槽位，客户端只将容器内通告的节点地址替换为宿主机随机映射地址。
func TestLatestCluster(t *testing.T) {
	ctx := t.Context()
	password := rand.Text()
	ctr, err := valkey.Run(ctx, testutil.ValkeyImage, testcontainers.WithCmdArgs("--cluster-enabled", "yes", "--requirepass", password))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(ctr)) })
	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)
	addr := strings.TrimPrefix(uri, "redis://")
	admin := testClient(t, addr, "", password)
	require.NoError(t, admin.ClusterAddSlotsRange(ctx, 0, cache.SlotCount-1).Err())
	require.Eventually(t, func() bool {
		return strings.Contains(admin.ClusterInfo(ctx).Val(), "cluster_state:ok")
	}, 10*time.Second, 50*time.Millisecond)
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{addr}, Password: password,
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: cache.SlotCount - 1, Nodes: []redis.ClusterNode{{Addr: addr}}}}, nil
		},
	})
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	c := &cache.Client{UniversalClient: cluster}
	w, r := NewWriter(c), NewReader(c)
	tenant, device, other := idgen.New(), idgen.New(), idgen.New()
	key := Key(tenant, device)
	probe := "iot:dp:probe:" + idgen.Compact(tenant) + ":{" + idgen.Compact(device) + "}"
	for _, k := range []string{key, probe} {
		slot, err := admin.ClusterKeySlot(ctx, k).Result()
		require.NoError(t, err)
		require.Equal(t, int64(cache.Slot(key)), slot)
	}
	require.NoError(t, w.Probe(ctx, tenant, device))
	require.Positive(t, admin.TTL(ctx, probe).Val())
	require.Zero(t, admin.Exists(ctx, key).Val())

	// 把上报与回填放到不同连接中交错提交，验证每个字段分别收敛到最大的采样时间。
	var group errgroup.Group
	group.SetLimit(8)
	var spread [64]uuid.UUID
	for i := range spread {
		spread[i] = idgen.New()
	}
	for i := range spread {
		group.Go(func() error {
			pts := []*eventv1.PropertyPoint{
				point("a", int64(i), strconv.Itoa(i)),
				point("b", int64(100-i), strconv.Itoa(i)),
			}
			if i%3 == 0 {
				return w.MarkBackfilled(ctx, tenant, device, pts)
			}
			// 同一批的另一台设备位于其他槽位，验证跨槽位提交。
			results := w.Apply(ctx, []Update{
				{TenantID: tenant, DeviceID: device, Points: pts},
				{TenantID: tenant, DeviceID: spread[i], Points: pts},
			})
			return errors.Join(results[0].Err, results[1].Err)
		})
	}
	require.NoError(t, group.Wait())
	require.NoError(t, w.MarkBackfilled(ctx, tenant, other, nil))
	ok, err := applyOne(ctx, w, tenant, device, point("a", 63, "替换"))
	require.NoError(t, err)
	require.True(t, ok)
	last, err := r.Get(ctx, tenant, spread[1], nil)
	require.NoError(t, err)
	require.Equal(t, "1", last.Values["a"].Value.GetStringValue())
	all, err := r.GetMany(ctx, tenant, []uuid.UUID{other, device})
	require.NoError(t, err)
	require.True(t, all[other].Complete)
	require.Empty(t, all[other].Values)
	require.True(t, all[device].Complete)
	require.Len(t, all[device].Values, 2)
	require.Equal(t, "替换", all[device].Values["a"].Value.GetStringValue())
	require.Equal(t, "0", all[device].Values["b"].Value.GetStringValue())
	require.Equal(t, int64(100), all[device].Values["b"].SampleTime.UnixMilli())
	verifyMerge(t, c, 2000)
}

// 只更改本测试私有、无持久化数据的容器。OOM 与只读状态下 PING 仍应成功。
func TestLatestWriteAvailability(t *testing.T) {
	ctx := t.Context()
	vk, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vk.Terminate()) })
	admin := vk.NewClient(t)
	writerPassword, readerPassword := rand.Text(), rand.Text()
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", "data-writer", "on", ">"+writerPassword,
		"~iot:dp:*", "+@all", "-@admin", "-@dangerous", "-keys", "-scan", "-randomkey").Err())
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", "data-api", "on", ">"+readerPassword,
		"%R~iot:dp:*", "+@read", "+@connection", "-@dangerous", "-keys", "-scan", "-randomkey").Err())
	writer := testClient(t, vk.Addr, "data-writer", writerPassword)
	reader := testClient(t, vk.Addr, "data-api", readerPassword)
	w, r := NewWriter(writer), NewReader(reader)
	tenant, device := idgen.New(), idgen.New()
	pts := []*eventv1.PropertyPoint{point("a", 1, "在线")}
	require.NoError(t, w.MarkBackfilled(ctx, tenant, device, pts))
	require.NoError(t, w.Probe(ctx, tenant, device))
	got, err := r.Get(ctx, tenant, device, []string{"a"})
	require.NoError(t, err)
	require.True(t, got.Complete)
	require.Equal(t, "在线", got.Values["a"].Value.GetStringValue())
	require.ErrorIs(t, NewWriter(reader).Probe(ctx, tenant, device), ErrUnavailable)
	_, err = applyOne(ctx, NewWriter(reader), tenant, device, pts...)
	require.ErrorIs(t, err, ErrUnavailable)
	verifyFailure := func(code string) {
		t.Helper()
		require.NoError(t, writer.Ping(ctx).Err())
		_, err := applyOne(ctx, w, tenant, device, pts...)
		for _, cause := range []error{err, w.Probe(ctx, tenant, device)} {
			require.ErrorIs(t, cause, ErrUnavailable)
			require.ErrorContains(t, cause, code)
		}
	}
	require.NoError(t, admin.ConfigSet(ctx, "maxmemory", "1").Err())
	verifyFailure("OOM")
	require.NoError(t, admin.ConfigSet(ctx, "maxmemory", "0").Err())
	require.NoError(t, w.Probe(ctx, tenant, device))
	require.NoError(t, admin.ReplicaOf(ctx, "127.0.0.1", "1").Err())
	verifyFailure("READONLY")
	require.NoError(t, admin.ReplicaOf(ctx, "NO", "ONE").Err())
	require.NoError(t, w.Probe(ctx, tenant, device))
	ok, err := applyOne(ctx, w, tenant, device, pts...)
	require.NoError(t, err)
	require.True(t, ok)

	for _, user := range []string{"data-writer", "unknown"} {
		t.Run(fmt.Sprintf("拒绝错误口令-%s", user), func(t *testing.T) {
			bad := NewWriter(testClient(t, vk.Addr, user, rand.Text()))
			require.ErrorIs(t, bad.Probe(t.Context(), tenant, device), ErrUnavailable)
		})
	}
}
