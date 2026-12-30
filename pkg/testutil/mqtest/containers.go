//go:build integration

package mqtest

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcvalkey "github.com/testcontainers/testcontainers-go/modules/valkey"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// 集成测试镜像，版本统一取自 testutil/images.go（与生产版本一致，禁止使用 latest，TEST-25）。
const (
	// NATSImage 为 NATS 镜像。
	NATSImage = testutil.NATSImage
	// PostgresImage 为 PostgreSQL 镜像。
	PostgresImage = testutil.PostgresImage
	// ValkeyImage 为 Valkey 镜像。
	ValkeyImage = testutil.ValkeyImage
)

// StartNATS 启动开启 JetStream 的 NATS 容器，返回客户端地址（nats://host:port）；测试结束时自动删除。
func StartNATS(tb testing.TB) string {
	tb.Helper()
	ctx := context.Background()
	c, err := tcnats.Run(ctx, NATSImage, testcontainers.WithCmd("-js"), testutil.NATSReady())
	testcontainers.CleanupContainer(tb, c)
	if err != nil {
		tb.Fatalf("mqtest: 启动 NATS 容器: %v", err)
	}
	url, err := c.ConnectionString(ctx)
	if err != nil {
		tb.Fatalf("mqtest: 获取 NATS 地址: %v", err)
	}
	return url
}

// StartPostgres 启动 PostgreSQL 容器，返回连接串；测试结束时自动删除。
func StartPostgres(tb testing.TB) string {
	tb.Helper()
	ctx := context.Background()
	c, err := tcpostgres.Run(ctx, PostgresImage,
		tcpostgres.WithDatabase("iot_test"),
		tcpostgres.WithUsername("iot_test"),
		tcpostgres.WithPassword("iot_test"),
		tcpostgres.BasicWaitStrategies(),
		testutil.PostgresInMemory(),
	)
	testcontainers.CleanupContainer(tb, c)
	if err != nil {
		tb.Fatalf("mqtest: 启动 PostgreSQL 容器: %v", err)
	}
	dsn, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		tb.Fatalf("mqtest: 获取 PostgreSQL 连接串: %v", err)
	}
	return dsn
}

// StartValkey 启动 Valkey 容器，返回连接地址（redis://host:port）；测试结束时自动删除。
func StartValkey(tb testing.TB) string {
	tb.Helper()
	ctx := context.Background()
	c, err := tcvalkey.Run(ctx, ValkeyImage)
	testcontainers.CleanupContainer(tb, c)
	if err != nil {
		tb.Fatalf("mqtest: 启动 Valkey 容器: %v", err)
	}
	url, err := c.ConnectionString(ctx)
	if err != nil {
		tb.Fatalf("mqtest: 获取 Valkey 地址: %v", err)
	}
	return url
}

// StartNATSCluster 在独立网络中启动三节点 JetStream 集群，按 n1～n3 返回客户端地址。
// 端口开放后选主可能尚未结束。调用方应等待首次建流成功。
func StartNATSCluster(t testing.TB) []string {
	t.Helper()
	ctx := t.Context()
	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("mqtest: 启动 NATS 集群: %v", err)
	}
	t.Cleanup(func() {
		if err := nw.Remove(context.WithoutCancel(ctx)); err != nil {
			t.Errorf("mqtest: 移除集群网络: %v", err)
		}
	})
	urls := make([]string, 3)
	for i, name := range []string{"n1", "n2", "n3"} {
		node, err := tcnats.Run(ctx, NATSImage, network.WithNetwork([]string{name}, nw), testutil.NATSReady(),
			testcontainers.WithCmd("-js", "--name", name, "--cluster_name", "mqtest",
				"--cluster", "nats://0.0.0.0:6222",
				"--routes", "nats://n1:6222,nats://n2:6222,nats://n3:6222"))
		testcontainers.CleanupContainer(t, node)
		if err != nil {
			t.Fatalf("mqtest: 启动 NATS 集群: %v", err)
		}
		urls[i], err = node.ConnectionString(ctx)
		if err != nil {
			t.Fatalf("mqtest: 启动 NATS 集群: %v", err)
		}
	}
	return urls
}
