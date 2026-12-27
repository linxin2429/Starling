//go:build integration

// Package testutil 在 scheduler 各测试包的 TestMain 中启动一次共享依赖，生产构建不包含该包。
package testutil

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	fixtures "github.com/linxin2429/Starling/pkg/testutil"
)

// Environment 只包含测试进程创建的容器。每个用例按需建立独立数据库、流和缓存。
type Environment struct {
	// Durable 为进程故障和容量验证开启数据库刷盘。
	Durable  bool
	Postgres *fixtures.Postgres
	Valkey   *fixtures.Valkey
	NATS     *tcnats.NATSContainer
}

// Run 从包级入口调用，任一依赖失败也会清理已启动的容器。
func (e *Environment) Run(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := e.open(ctx); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	code := m.Run()
	err := errors.Join(testcontainers.TerminateContainer(e.NATS), e.Valkey.Terminate(), e.Postgres.Terminate())
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return code
}

func (e *Environment) open(ctx context.Context) error {
	var err error
	start := fixtures.StartPostgres
	if e.Durable {
		start = fixtures.StartDurablePostgres
	}
	e.Postgres, err = start(ctx)
	if err != nil {
		return err
	}
	e.Valkey, err = fixtures.StartValkey(ctx)
	if err != nil {
		return errors.Join(err, e.Postgres.Terminate())
	}
	e.NATS, err = tcnats.Run(ctx, fixtures.NATSImage, testcontainers.WithCmd("-js", "-sd", "/data"),
		fixtures.NATSReady())
	if err != nil {
		return errors.Join(err, testcontainers.TerminateContainer(e.NATS), e.Valkey.Terminate(), e.Postgres.Terminate())
	}
	return nil
}
