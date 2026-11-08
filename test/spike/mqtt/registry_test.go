package mqttspike

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newMiniRegistry(t *testing.T) (*Registry, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewRegistry(rdb, ""), mr
}

func TestRegistryClaimAndRelease(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	reg, _ := newMiniRegistry(t)

	e1, err := reg.NextEpoch(ctx, "pk.dn")
	require.NoError(t, err)
	e2, err := reg.NextEpoch(ctx, "pk.dn")
	require.NoError(t, err)
	require.Equal(t, e1+1, e2)

	// 竞态：较新的 epoch 先写入，较旧的 epoch 写入失败。
	res, err := reg.Claim(ctx, Session{ClientID: "pk.dn", Node: "b", Epoch: e2, Conn: "c2"})
	require.NoError(t, err)
	assert.Equal(t, ClaimResult{Won: true}, res)
	res, err = reg.Claim(ctx, Session{ClientID: "pk.dn", Node: "a", Epoch: e1, Conn: "c1"})
	require.NoError(t, err)
	assert.Equal(t, ClaimResult{Won: false, PrevNode: "b", PrevEpoch: e2}, res)
	res, err = reg.Claim(ctx, Session{ClientID: "pk.dn", Node: "a", Epoch: e2, Conn: "c1"})
	require.NoError(t, err)
	assert.False(t, res.Won, "相等的 epoch 也不能覆盖")

	// 接管：更大的 epoch 写入成功，并返回旧会话所在节点。
	e3, err := reg.NextEpoch(ctx, "pk.dn")
	require.NoError(t, err)
	res, err = reg.Claim(ctx, Session{ClientID: "pk.dn", Node: "a", Epoch: e3, Conn: "c3"})
	require.NoError(t, err)
	assert.Equal(t, ClaimResult{Won: true, PrevNode: "b", PrevEpoch: e2}, res)

	s, ok, err := reg.Get(ctx, "pk.dn")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, Session{ClientID: "pk.dn", Node: "a", Epoch: e3, Conn: "c3"}, s)

	// 被接管的旧连接断开时不能删除新会话。
	deleted, err := reg.Release(ctx, "pk.dn", e2)
	require.NoError(t, err)
	assert.False(t, deleted)
	deleted, err = reg.Release(ctx, "pk.dn", e3)
	require.NoError(t, err)
	assert.True(t, deleted)
	_, ok, err = reg.Get(ctx, "pk.dn")
	require.NoError(t, err)
	assert.False(t, ok)

	// 计数器不随会话删除：epoch 永远递增。
	e4, err := reg.NextEpoch(ctx, "pk.dn")
	require.NoError(t, err)
	assert.Equal(t, e3+1, e4)
}

func TestRegistryGetMany(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	reg, _ := newMiniRegistry(t)
	_, err := reg.Claim(ctx, Session{ClientID: "pk.a", Node: "n1", Epoch: 3, Conn: "x"})
	require.NoError(t, err)
	got, err := reg.GetMany(ctx, []string{"pk.a", "pk.missing"})
	require.NoError(t, err)
	assert.Equal(t, []Session{{ClientID: "pk.a", Node: "n1", Epoch: 3, Conn: "x"}, {ClientID: "pk.missing"}}, got)
}

func TestRegistryErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	reg, mr := newMiniRegistry(t)

	mr.HSet(reg.sessionKey("pk.bad"), "epoch", "x", "node", "n", "conn", "c")
	_, _, err := reg.Get(ctx, "pk.bad")
	require.ErrorIs(t, err, errBadSession)
	_, err = reg.GetMany(ctx, []string{"pk.bad"})
	require.ErrorIs(t, err, errBadSession)
	_, err = reg.Claim(ctx, Session{ClientID: "pk.bad", Node: "n", Epoch: 1})
	require.Error(t, err, "旧 epoch 不是数字时 Lua 比较失败")

	mr.SetError("模拟故障")
	_, err = reg.NextEpoch(ctx, "pk.dn")
	require.Error(t, err)
	_, err = reg.Claim(ctx, Session{ClientID: "pk.dn", Node: "n", Epoch: 1})
	require.Error(t, err)
	_, err = reg.Release(ctx, "pk.dn", 1)
	require.Error(t, err)
	_, _, err = reg.Get(ctx, "pk.dn")
	require.Error(t, err)
	_, err = reg.GetMany(ctx, []string{"pk.dn"})
	require.Error(t, err)
}
