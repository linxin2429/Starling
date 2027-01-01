//go:build integration

package data

import (
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// openDeployed 按部署脚本中 processor 一行的授权建立账号，返回管理员与该账号的连接。漏配键前缀时用例会失败。
func openDeployed(t *testing.T) (admin, client *cache.Client) {
	t.Helper()
	addr, err := url.Parse(mqtest.StartValkey(t))
	require.NoError(t, err)
	password := idgen.NewString()
	open := func(user string) *cache.Client {
		cfg := cache.DefaultConfig("processor")
		cfg.Addrs, cfg.Username = []string{addr.Host}, user
		if user != "" {
			cfg.Password = password
		}
		c, err := cache.Open(cfg, cache.WithContextTimeout())
		require.NoError(t, err)
		return c
	}
	admin = open("")
	t.Cleanup(func() { require.NoError(t, admin.Close()) })

	script, err := os.ReadFile("../../../../deploy/valkey/start.sh")
	require.NoError(t, err)
	vars := make(map[string]string)
	for _, m := range regexp.MustCompile(`(?m)^([A-Z_]+)="(.*)"$`).FindAllStringSubmatch(string(script), -1) {
		vars[m[1]] = os.Expand(m[2], func(name string) string { return vars[name] })
	}
	user := regexp.MustCompile(`(?m)^user processor on >\S+ (.+)$`).FindStringSubmatch(string(script))
	require.Len(t, user, 2)
	rights := strings.Fields(os.Expand(user[1], func(name string) string { return vars[name] }))
	args := make([]any, 0, 5+len(rights))
	args = append(args, "ACL", "SETUSER", "processor", "on", ">"+password)
	for _, right := range rights {
		args = append(args, right)
	}
	require.NoError(t, admin.Do(t.Context(), args...).Err())
	return admin, open("processor")
}

func TestValkeyAdapters(t *testing.T) {
	admin, client := openDeployed(t)
	clk := clock.NewFake(time.Unix(3000000, 0))
	c := breaker(t, clk, "valkey", CircuitPolicy{Failures: 1, CloseSuccesses: 1, ProbeInterval: time.Minute})
	w := NewWindow(client, clk, c)
	t.Run("先处理重发报文", func(t *testing.T) {
		checkWindow(t, client, NewWindow(client, clk, breaker(t, clk, "valkey", CircuitPolicy{Failures: 5})))
	})
	s := NewSessions(session.NewReaderWithClock(client, clk), c)
	devices := []biz.DeviceRef{
		{ProductKey: "Product1", DeviceName: "meter0"},
		{ProductKey: "Product1", DeviceName: "meter1"},
		{ProductKey: "Product1", DeviceName: "meter2"},
	}
	ctx := t.Context()
	require.NoError(t, admin.Set(ctx, session.Key("Product1", "meter1"), "broken", time.Minute).Err())
	online := session.Session{
		TenantID: idgen.New(), DeviceID: idgen.New(), ProductID: idgen.New(), Node: "node-1", ConnectionID: "Product1.meter2#9",
		Epoch: 9, ConnectTime: clk.Now(), Revision: 1, MQTTVersion: "3.1.1",
	}
	require.NoError(t, admin.HSet(ctx, session.Key("Product1", "meter2"), session.Encode(online)).Err())
	rows, err := s.Lookup(ctx, devices)
	require.NoError(t, err)
	require.False(t, rows[0].Found)
	require.ErrorIs(t, rows[1].Err, session.ErrInvalidSession)
	require.True(t, rows[2].Found)
	require.Equal(t, online.DeviceID, rows[2].DeviceID)
	require.Equal(t, online.Epoch, rows[2].Epoch)
	require.Equal(t, online.Node, rows[2].Node)
	now := float64(clk.Now().UnixMilli())
	require.NoError(t, admin.ZAdd(ctx, session.NodeIndexKey(),
		redis.Z{Member: online.Node, Score: now + 1}, redis.Z{Member: "node-2", Score: now}).Err())
	nodes, err := s.Nodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{online.Node}, nodes)
	// 会话与节点由 connector 写入，processor 只能读取。
	require.ErrorContains(t, client.Del(ctx, session.Key("Product1", "meter2")).Err(), "NOPERM")
	require.ErrorContains(t, client.ZRem(ctx, session.NodeIndexKey(), online.Node).Err(), "NOPERM")
	require.NoError(t, client.Close())
	_, err = s.Nodes(ctx)
	require.Error(t, err)
	_, err = s.Nodes(ctx)
	require.ErrorIs(t, err, gobreaker.ErrOpenState)
	_, err = s.Lookup(ctx, devices)
	require.ErrorIs(t, err, gobreaker.ErrOpenState)
	_, err = w.Lookup(ctx, nil)
	require.Error(t, err)
	require.Error(t, w.Record(ctx, nil))
}

func checkWindow(t *testing.T, client *cache.Client, w *Window) {
	t.Helper()
	ctx := t.Context()
	key := biz.DedupKey{
		TenantID: idgen.New(), DeviceID: idgen.New(), Bucket: 10000,
		Digest: [8]byte{0, 0, 0xfe, 4, 6, 13, 9, 90}, Source: [2]byte{0xff, 0},
	}
	name := prefix(key) + strconv.FormatInt(key.Bucket, 10)
	require.NoError(t, w.Record(ctx, []biz.DedupEntry{{Key: key, Code: 6103}, {Key: key, Code: 200}}))
	ttl, err := client.TTL(ctx, name).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, 14*time.Minute)
	require.LessOrEqual(t, ttl, 15*time.Minute)
	value, err := client.HGet(ctx, name, string(key.Digest[:])).Result()
	require.NoError(t, err)
	require.Equal(t, "6103\xff\x00", value)
	early, late, other := key, key, key
	early.Bucket -= 2
	early.Source = [2]byte{5, 6}
	late.Bucket -= 3
	other.TenantID = idgen.New()
	hits, err := w.Lookup(ctx, []biz.DedupKey{key, early, late, other})
	require.NoError(t, err)
	require.Equal(t, []biz.DedupHit{{Found: true, Own: true, Code: 6103}, {Found: true, Code: 6103}, {}, {}}, hits)
	for _, bad := range []string{"2", "wrong"} {
		require.NoError(t, client.HSet(ctx, name, string(key.Digest[:]), bad).Err())
		_, err = w.Lookup(ctx, []biz.DedupKey{key})
		require.Error(t, err)
	}
}
