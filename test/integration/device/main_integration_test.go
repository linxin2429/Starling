//go:build integration

// Package device 的服务级集成场景通过公开入口运行 device。真实的 PostgreSQL、NATS 和 SeaweedFS 由
// testcontainers 提供，iam 和 product 仅模拟本场景涉及的内部方法。
package device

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
	s3      *pkgtestutil.SeaweedFS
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
	if s3, err = pkgtestutil.StartSeaweedFS(ctx, "iot-exports"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = s3.Terminate(context.Background()) }()
	return m.Run()
}

// ensureStreams 模拟部署时的 iotctl nats init，按默认分区数准备状态事件与调试上行流。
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
	o := mq.StreamOptions{}
	streams := []jetstream.StreamConfig{mq.DomainStream(o), mq.AuditStream(o), mq.TasksStream(o), mq.DLQStream(o)}
	for p := range mq.DefaultPartitions {
		streams = append(streams, mq.EventsStream(p, o), mq.UplinkStream(p, o))
	}
	return mq.EnsureStreams(ctx, js, streams...)
}
