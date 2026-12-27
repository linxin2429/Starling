//go:build integration

// Package product 是 product 的服务级集成场景（product 设计文档第 17 节）：在进程内经 services/product/server 的公开入口
// 启动真实的 product，PostgreSQL、NATS 由 testcontainers 提供。iam 替身只解析角色权限，脚本池替身拒绝草稿调用。
// 用户主体以测试持有的 apigw 签名密钥签发内部令牌（与 apigw 转码后的调用相同），下游服务以各自的服务身份经
// pkg/productclient 调用内部接口；走通建产品 → 编辑物模型 → 发布 → 内部接口读取 → tsl.published 事件 → 产品缓存经
// dom.product.product.changed 广播失效。
//
// 本包只作场景验收：test 模块的覆盖率只统计本模块，不计入 services/product 的 cover-diff（设计第 19 节）。
package product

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

// 包级共享的依赖容器（TEST-26：每个测试包启动一次）。
var (
	pg      *pkgtestutil.Postgres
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

// ensureStreams 按 pkg/mq 的定义创建 DOMAIN 与 AUDIT（部署中由 iotctl nats init 完成，product 启动时只校验这两个）。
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
	return mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}))
}
