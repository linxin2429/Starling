//go:build integration

package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/valkey"
)

// Valkey 是测试用的 Valkey 容器：开启 requirepass，口令每次运行随机生成。
// 测试包通常在 TestMain 中启动一次，各测试用独立的 key 前缀隔离（TEST-26）。
type Valkey struct {
	ctr *valkey.ValkeyContainer
	// Addr 为映射到宿主机的 host:port。
	Addr string
	// Password 为 default 用户的口令。
	Password string
}

// StartValkey 启动 Valkey 容器（随机映射端口）。
func StartValkey(ctx context.Context) (*Valkey, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return nil, fmt.Errorf("testutil: 生成口令: %w", err)
	}
	password := hex.EncodeToString(b)
	ctr, err := valkey.Run(ctx, ValkeyImage, testcontainers.WithCmdArgs("--requirepass", password))
	if err != nil {
		if ctr != nil {
			_ = testcontainers.TerminateContainer(ctr)
		}
		return nil, fmt.Errorf("testutil: 启动 Valkey: %w", err)
	}
	uri, err := ctr.ConnectionString(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(ctr)
		return nil, fmt.Errorf("testutil: 获取 Valkey 地址: %w", err)
	}
	return &Valkey{ctr: ctr, Addr: strings.TrimPrefix(uri, "redis://"), Password: password}, nil
}

// NewClient 创建连接该容器的 go-redis 客户端（已带口令），客户端在 tb 结束时关闭。
func (v *Valkey) NewClient(tb testing.TB) *redis.Client {
	tb.Helper()
	client := redis.NewClient(&redis.Options{Addr: v.Addr, Password: v.Password})
	tb.Cleanup(func() { _ = client.Close() })
	return client
}

// Terminate 停止并删除容器。
func (v *Valkey) Terminate() error {
	return testcontainers.TerminateContainer(v.ctr)
}
