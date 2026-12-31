package inbox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/testutil/redistest"
)

// storeCase 是两种实现共用的语义测试。
func storeCase(t *testing.T, s Store, advance func(time.Duration)) {
	t.Helper()
	ctx := t.Context()
	type want struct {
		acquired   bool
		inProgress bool
	}
	acquire := func(key string, lease time.Duration, w want, msg string) time.Duration {
		t.Helper()
		acquired, remaining, err := s.Acquire(ctx, key, lease)
		require.NoError(t, err, msg)
		assert.Equal(t, w.acquired, acquired, msg)
		assert.Equal(t, w.inProgress, remaining > 0, msg)
		return remaining
	}
	acquire("c:1", time.Minute, want{acquired: true}, "首次登记取得租约")
	remaining := acquire("c:1", time.Minute, want{inProgress: true}, "租约未到期：处理中")
	assert.LessOrEqual(t, remaining, time.Minute, "返回剩余租期")

	require.NoError(t, s.Release(ctx, "c:1"))
	acquire("c:1", time.Second, want{acquired: true}, "Release 后可以再次处理")
	advance(2 * time.Second)
	acquire("c:1", time.Second, want{acquired: true}, "租约到期（如进程崩溃）后可以再次处理")

	require.NoError(t, s.Complete(ctx, "c:1", time.Hour))
	advance(2 * time.Second)
	acquire("c:1", time.Second, want{}, "已完成：不是处理中")

	advance(2 * time.Hour)
	acquire("c:1", time.Second, want{acquired: true}, "去重期过后重新登记")

	_, _, err := s.Acquire(ctx, "x", 0)
	require.ErrorIs(t, err, ErrInvalidTTL)
	require.ErrorIs(t, s.Complete(ctx, "x", -time.Second), ErrInvalidTTL)
}

func TestMemory(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	m := NewMemory(clk)
	storeCase(t, m, clk.Advance)
	assert.Equal(t, 1, m.Len())

	// 摊还清理：大量过期记录在后续写入时被删除。
	for i := range sweepEvery {
		require.NoError(t, m.Complete(t.Context(), uuid.NewString()+string(rune(i)), time.Second))
	}
	clk.Advance(time.Hour)
	for range sweepEvery {
		_, _, err := m.Acquire(t.Context(), "k", time.Minute)
		require.NoError(t, err)
	}
	m.mu.Lock()
	n := len(m.entries)
	m.mu.Unlock()
	assert.Less(t, n, sweepEvery, "过期记录已被清理")
	assert.NotNil(t, NewMemory(nil).clock)
}

func TestValkey(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	v := NewValkey(client, "")
	storeCase(t, v, mr.FastForward)
	assert.True(t, mr.Exists(DefaultPrefix+"c:1"), "键带默认前缀")
	assert.Equal(t, "custom:", NewValkey(client, "custom:").prefix)

	// 处理中但键没有过期时间（PTTL 为 -1）：仍按处理中返回最小剩余租期。
	require.NoError(t, mr.Set(DefaultPrefix+"no-ttl", valueInProgress))
	acquired, remaining, err := v.Acquire(t.Context(), "no-ttl", time.Second)
	require.NoError(t, err)
	assert.False(t, acquired)
	assert.Equal(t, minInProgress, remaining)
	// 旧版本写入的其他取值视为已完成。
	require.NoError(t, mr.Set(DefaultPrefix+"legacy", "1"))
	acquired, remaining, err = v.Acquire(t.Context(), "legacy", time.Second)
	require.NoError(t, err)
	assert.False(t, acquired)
	assert.Zero(t, remaining)

	redistest.Disconnect(mr)
	_, _, err = v.Acquire(t.Context(), "k", time.Second)
	require.Error(t, err)
	require.Error(t, v.Complete(t.Context(), "k", time.Second))
	require.Error(t, v.Release(t.Context(), "k"))
}

// scriptResultClient 让 Lua 脚本返回指定结果，用于覆盖脚本返回值异常的分支。
type scriptResultClient struct {
	redis.UniversalClient
	result any
}

func (c scriptResultClient) EvalSha(_ context.Context, _ string, _ []string, _ ...any) *redis.Cmd {
	return redis.NewCmdResult(c.result, nil)
}

func TestValkeyScriptResult(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	tests := []struct {
		name    string
		result  any
		wantErr string
	}{
		{"返回值个数不对", []any{int64(1)}, "期望 2 个"},
		{"未知状态", []any{int64(9), int64(0)}, "未知状态"},
		{"类型不对", "OK", "登记"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			v := NewValkey(scriptResultClient{UniversalClient: client, result: tt.result}, "")
			_, _, err := v.Acquire(t.Context(), "k", time.Minute)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestValkeyAcquireAtomic 验证 Acquire 在一次往返中原子地读取取值与租期：
// 「已完成」的长保留期不会被当作「处理中」的剩余租期返回。
func TestValkeyAcquireAtomic(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	v := NewValkey(client, "")
	acquired, _, err := v.Acquire(t.Context(), "k", time.Second)
	require.NoError(t, err)
	require.True(t, acquired)
	require.NoError(t, v.Complete(t.Context(), "k", 24*time.Hour))
	acquired, remaining, err := v.Acquire(t.Context(), "k", time.Second)
	require.NoError(t, err)
	assert.False(t, acquired)
	assert.Zero(t, remaining, "已完成：不返回剩余租期")
	assert.Equal(t, 24*time.Hour, mr.TTL(DefaultPrefix+"k"), "Acquire 不改变已完成记录的保留期")
}

func TestMarkTx(t *testing.T) {
	t.Parallel()
	mid := uuid.Must(uuid.NewV7())
	tests := []struct {
		name     string
		affected int64
		err      error
		first    bool
	}{
		{"首次处理", 1, nil, true},
		{"已处理过", 0, nil, false},
		{"数据库错误", 0, errors.New("连接中断"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fake := dbtest.New()
			fake.On(`INSERT INTO mq_inbox`).Affect(tt.affected).Fail(tt.err)
			d, err := db.FromSQLDB(fake.Open(), db.Config{})
			require.NoError(t, err)
			t.Cleanup(d.Close)
			first, err := MarkTx(t.Context(), d.Gorm(), "notify-send", mid)
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.first, first)
			calls := fake.Calls()
			require.Len(t, calls, 1)
			assert.Contains(t, calls[0].SQL, "ON CONFLICT (consumer, mid) DO NOTHING")
			assert.Equal(t, []any{"notify-send", mid}, calls[0].Args)
		})
	}
}
