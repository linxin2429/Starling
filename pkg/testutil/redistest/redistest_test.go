package redistest

import (
	"net"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestDisconnect(t *testing.T) {
	m := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: m.Addr(), MaxRetries: -1})
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	require.NoError(t, client.Set(t.Context(), "k", "v", 0).Err())

	Disconnect(m)
	// 首次命令使用已有连接，之后都要重新建连。
	for range 3 {
		require.Error(t, client.Get(t.Context(), "k").Err())
	}
	taken, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", m.Addr())
	if err == nil {
		require.NoError(t, taken.Close())
	}
	require.Error(t, err, "端口仍被占用，其他用例不能复用")
}
