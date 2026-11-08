//go:build integration

package testutil

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/valkey"
)

// StartValkey 启动 Valkey 容器，返回连接 URL（redis://host:port）与清理函数。
// 测试包通常在 TestMain 中调用一次，各测试用独立的 key 前缀隔离（TEST-26）。
func StartValkey(ctx context.Context) (url string, terminate func(), err error) {
	ctr, err := valkey.Run(ctx, ValkeyImage)
	if err != nil {
		if ctr != nil {
			_ = testcontainers.TerminateContainer(ctr)
		}
		return "", nil, err
	}
	url, err = ctr.ConnectionString(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(ctr)
		return "", nil, err
	}
	return url, func() { _ = testcontainers.TerminateContainer(ctr) }, nil
}

// NewValkeyClient 按连接 URL 创建 go-redis 客户端，客户端在 tb 结束时关闭。
func NewValkeyClient(tb testing.TB, url string) *redis.Client {
	tb.Helper()
	opts, err := redis.ParseURL(url)
	if err != nil {
		tb.Fatalf("解析 Valkey 地址: %v", err)
	}
	client := redis.NewClient(opts)
	tb.Cleanup(func() { _ = client.Close() })
	return client
}
