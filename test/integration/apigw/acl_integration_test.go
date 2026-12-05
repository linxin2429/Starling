//go:build integration

package apigw

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestValkeyACL 以 apigw 的 ACL 用户（规则与 deploy/valkey/start.sh 一致）确认：三个前缀可写、脚本与 WAITAOF 可用
// （设计第 7.1 节、ADR-0031 约定 7），其他服务的前缀、遍历 keyspace 与管理类命令被拒。
func TestValkeyACL(t *testing.T) {
	ctx := context.Background()
	c := redis.NewClient(&redis.Options{Addr: valkey.Addr, Username: apigwValkeyUser, Password: apigwValkeyPassword})
	t.Cleanup(func() { _ = c.Close() })
	// 同一连接上执行：WAITAOF 等待的是本连接此前写入的落盘
	conn := c.Conn()
	t.Cleanup(func() { _ = conn.Close() })
	t.Cleanup(func() {
		_ = c.Del(context.Background(), "iot:apigw:acl:x", "iot:rl:apigw:acl:x", "iot:nonce:apigw:acl:x", "iot:apigw:acl").
			Err()
	})

	const setScript = "return redis.call('SET', KEYS[1], '1')"
	tests := []struct {
		name string
		args []any
		// want 为期望的结果（成功时）；denied 为 true 时期望错误含 NOPERM
		want   any
		denied bool
	}{
		{name: "apigw 前缀可写", args: []any{"SET", "iot:apigw:acl:x", "1"}, want: "OK"},
		{name: "限流前缀可写", args: []any{"SET", "iot:rl:apigw:acl:x", "1", "PX", 60000}, want: "OK"},
		{name: "nonce 前缀可写", args: []any{"SET", "iot:nonce:apigw:acl:x", "1", "NX", "PX", 60000}, want: "OK"},
		{name: "脚本写自己的前缀", args: []any{"EVAL", setScript, 1, "iot:apigw:acl"}, want: "OK"},
		{name: "WAITAOF 本地落盘", args: []any{"WAITAOF", 1, 0, 1000}, want: []any{int64(1), int64(0)}},
		{name: "脚本写他人前缀", args: []any{"EVAL", setScript, 1, "iot:iam:acl"}, denied: true},
		{name: "读 iam 前缀", args: []any{"GET", "iot:iam:x"}, denied: true},
		{name: "写会话前缀", args: []any{"SET", "iot:sess:x", "1"}, denied: true},
		{name: "SCAN", args: []any{"SCAN", 0}, denied: true},
		{name: "KEYS", args: []any{"KEYS", "*"}, denied: true},
		{name: "FLUSHALL", args: []any{"FLUSHALL"}, denied: true},
		{name: "CONFIG GET", args: []any{"CONFIG", "GET", "appendonly"}, denied: true},
	}
	// 子测试按顺序执行（WAITAOF 在前面的写入之后）
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := conn.Do(ctx, tt.args...).Result()
			if tt.denied {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "NOPERM")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
