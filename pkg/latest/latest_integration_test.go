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
	"github.com/linxin2429/Starling/pkg/clock"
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
	for _, k := range []string{key, probe, ProofKey(tenant, device)} {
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
	verifyClusterProof(t, c)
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

func TestProofACL(t *testing.T) {
	ctx := t.Context()
	vk, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vk.Terminate()) })
	admin := vk.NewClient(t)
	wp, rp := rand.Text(), rand.Text()
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", "data-writer", "on", ">"+wp, "~iot:dp:*", "~iot:dp-proof:*",
		"+@connection", "+hmget", "+hvals", "+hset", "+hdel", "+del", "+time", "+expire", "+evalsha", "+eval").Err())
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", "rule-eval", "on", ">"+rp, "%R~iot:dp:*", "%R~iot:dp-proof:*",
		"+@connection", "+hmget", "+hstrlen", "+time", "+evalsha_ro", "+eval_ro").Err())
	epoch := idgen.New()
	writer := testClient(t, vk.Addr, "data-writer", wp)
	reader := testClient(t, vk.Addr, "rule-eval", rp)
	w, err := NewProofWriter(writer, epoch)
	require.NoError(t, err)
	r, err := NewRuleReader(reader, epoch)
	require.NoError(t, err)
	u := report(time.Now().Add(30 * time.Second))
	empty := u
	empty.Points = nil
	fill := w.Apply(ctx, []Update{empty})[0]
	require.NoError(t, fill.Err)
	require.NoError(t, w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, nil, BackfillEvidence{
		FillID: fill.FillID, HistoryComplete: true, CheckpointReady: true,
	}))
	require.NoError(t, w.Apply(ctx, []Update{u})[0].Err)
	require.Error(t, reader.HSet(ctx, ProofKey(u.TenantID, u.DeviceID), "A", "bad").Err())
	fields := map[uuid.UUID][]string{u.DeviceID: {"A", "missing"}, idgen.New(): {"A"}}
	for range 2 {
		all, err := r.GetManyFields(ctx, u.TenantID, fields)
		require.NoError(t, err)
		require.Equal(t, u.MID, all[u.DeviceID].Proofs["A"].MID)
		require.Equal(t, "absent", all[u.DeviceID].Missing["missing"])
		require.Len(t, all, 2)
	}
	badClock := clock.NewFake(time.Now().Add(-time.Minute))
	skew, err := NewRuleReader(reader, epoch, badClock)
	require.NoError(t, err)
	stale, err := skew.GetManyFields(ctx, u.TenantID, fields)
	require.Error(t, err)
	require.Empty(t, stale)
	badClock.Advance(time.Minute)
	_, err = skew.GetManyFields(ctx, u.TenantID, fields)
	require.Error(t, err)
	cross, err := r.GetManyFields(ctx, idgen.New(), fields)
	require.NoError(t, err)
	require.Empty(t, cross[u.DeviceID].Values)
	require.NoError(t, admin.ScriptFlush(ctx).Err())
	require.NoError(t, admin.Del(ctx, ProofKey(u.TenantID, u.DeviceID)).Err())
	absent, err := r.GetManyFields(ctx, u.TenantID, fields)
	require.NoError(t, err)
	require.Empty(t, absent[u.DeviceID].Values)
}

// 两台设备使用不同槽，单台设备的值和证明必须由同一条读写脚本处理。
func verifyClusterProof(t *testing.T, c *cache.Client) {
	t.Helper()
	ctx := t.Context()
	epoch, tenant := idgen.New(), idgen.New()
	w, err := NewProofWriter(c, epoch)
	require.NoError(t, err)
	r, err := NewRuleReader(c, epoch)
	require.NoError(t, err)
	now := clock.Real().Now().Add(time.Minute)
	updates := []Update{report(now), report(now)}
	updates[0].TenantID, updates[1].TenantID = tenant, tenant
	for cache.Slot(Key(tenant, updates[0].DeviceID)) == cache.Slot(Key(tenant, updates[1].DeviceID)) {
		updates[1].DeviceID = idgen.New()
	}
	empty := []Update{{TenantID: tenant, DeviceID: updates[0].DeviceID}, {TenantID: tenant, DeviceID: updates[1].DeviceID}}
	fields := make(map[uuid.UUID][]string)
	for i, result := range w.Apply(ctx, empty) {
		require.NoError(t, result.Err)
		id := empty[i].DeviceID
		fields[id] = []string{"A"}
		require.NoError(t, w.MarkProofBackfilled(ctx, tenant, id, nil, BackfillEvidence{
			FillID: result.FillID, HistoryComplete: true, CheckpointReady: true,
		}))
	}
	for _, result := range w.Apply(ctx, updates) {
		require.NoError(t, result.Err)
		require.True(t, result.Complete)
	}
	out, err := r.GetManyFields(ctx, tenant, fields)
	require.NoError(t, err)
	for i := range updates {
		v := out[updates[i].DeviceID]
		require.Equal(t, updates[i].MID, v.Proofs["A"].MID)
	}
	// 宿主时钟失证后不能修改已经发布的证明，即便另一台宿主仍能读到它。
	skew, err := NewProofWriter(c, epoch, clock.NewFake(now.Add(time.Minute)))
	require.NoError(t, err)
	updates[0].MID = idgen.New()
	require.ErrorIs(t, skew.Apply(ctx, updates[:1])[0].Err, ErrUnavailable)
	again, err := r.GetManyFields(ctx, tenant, fields)
	require.NoError(t, err)
	require.Equal(t, out, again)
}
