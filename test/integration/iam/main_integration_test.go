//go:build integration

// Package iam 是 iam 的服务级集成场景（iam 设计文档第 17 节）：在进程内经 services/iam/server 的公开入口启动 iam，
// PostgreSQL、Valkey、NATS 由 testcontainers 提供，走通 bootstrap → 建租户 → 租户管理员首次登录 → 部门 / 角色 / 用户 →
// 数据范围 → AK/SK 解析 → 审计可查的完整链路。
//
// 本包只作场景验收：test 模块的覆盖率只统计本模块，不计入 services/iam 的 cover-diff，iam 的行覆盖仍由其模块内的
// 单元与集成测试保证。
package iam

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/linxin2429/Starling/pkg/mq"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
)

// 包级共享的依赖容器（TEST-26：每个测试包启动一次）。AUDIT 是 WorkQueue，同一 NATS 上的多个 iam 实例共用 durable
// iam-audit 会互相抢消息，因此本包只启动一个 iam。
var (
	pg      *pkgtestutil.Postgres
	valkey  *pkgtestutil.Valkey
	natsURL string
)

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var err error
	if pg, err = pkgtestutil.StartPostgres(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = pg.Terminate() }()
	if valkey, err = pkgtestutil.StartValkey(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = valkey.Terminate() }()
	nc, err := tcnats.Run(ctx, pkgtestutil.NATSImage, testcontainers.WithCmd("-js"), pkgtestutil.NATSReady())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(nc) }()
	if natsURL, err = nc.ConnectionString(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := ensureStreams(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// ensureStreams 按 pkg/mq 的定义创建 DOMAIN / AUDIT / DLQ（部署中由 iotctl nats init 完成，iam 启动时只校验）。
func ensureStreams(ctx context.Context) error {
	c, err := nats.Connect(natsURL)
	if err != nil {
		return fmt.Errorf("连接 NATS: %w", err)
	}
	defer c.Close()
	js, err := jetstream.New(c)
	if err != nil {
		return fmt.Errorf("创建 JetStream 客户端: %w", err)
	}
	return mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}),
		mq.DLQStream(mq.StreamOptions{}))
}
