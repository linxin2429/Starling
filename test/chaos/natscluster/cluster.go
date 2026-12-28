//go:build integration || spike

// Package natscluster 用仓库的服务授权和集群配置启动三个独立的 JetStream 节点，仅作用于当前测试创建的容器。
package natscluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/moby/moby/client"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// Cluster 持有同一私有网络的三个节点。Conn 和 JS 使用集群的临时 iotctl 身份，业务客户另按服务身份连接。
type Cluster struct {
	Conn *nats.Conn
	JS   jetstream.JetStream
	// SourceEpoch 与 DeliveryTenant 是本次隔离集群 ACL 中唯一登记的来源代及投递租户。
	SourceEpoch, DeliveryTenant uuid.UUID
	nodes                       map[string]testcontainers.Container
	secrets                     map[string]string
	urls                        []string
}

// URLs 返回宿主机可访问的三个地址。节点只向私有网络公布容器地址，外部连接要忽略发现的地址。
func (c *Cluster) URLs() []string { return slices.Clone(c.urls) }

// Password 返回指定 NATS 用户的临时口令。未知用户名返回空字符串。
func (c *Cluster) Password(user string) string { return c.secrets[user] }

// Start 建立集群，等待临时三副本流确认所有节点同步，结束时回收容器、存储与私有网络。
func Start(tb testing.TB) *Cluster {
	tb.Helper()
	ctx := tb.Context()
	net, err := network.New(ctx)
	require.NoError(tb, err)
	tb.Cleanup(func() { require.NoError(tb, net.Remove(context.WithoutCancel(ctx))) })
	base := configDir(tb)
	c := &Cluster{
		nodes:       make(map[string]testcontainers.Container),
		SourceEpoch: idgen.New(), DeliveryTenant: idgen.New(),
	}
	// 和实际部署共用渲染器。副本仅能向各自的验证槽发布消息。
	render := exec.CommandContext(ctx, "bash", "./render-p3.sh", //nolint:gosec // G204，固定仓库脚本，参数仅含本进程生成且脚本复核的 UUIDv7。
		c.SourceEpoch.String(), c.DeliveryTenant.String(), "dual")
	render.Dir = base
	server, err := render.Output()
	require.NoError(tb, err)
	creds, secrets := credentials(tb, server)
	c.secrets = secrets
	names := []string{"nats", "nats-2", "nats-3"}
	token := rand.Text()
	creds["IOT_NATS_CLUSTER_PASSWORD"] = token
	for i, name := range names {
		creds[fmt.Sprintf("IOT_NATS_ROUTE_%d", i+1)] = "nats-route://load-route:" + token + "@" + name + ":6222"
	}
	for _, name := range names {
		env := maps.Clone(creds)
		env["IOT_NATS_SERVER_NAME"] = name
		ctr, err := testcontainers.Run(ctx, testutil.NATSImage+"-alpine",
			network.WithNetwork([]string{name}, net),
			testcontainers.WithEnv(env),
			testcontainers.WithExposedPorts("4222/tcp"),
			testcontainers.WithFiles(testcontainers.ContainerFile{
				Reader: bytes.NewReader(server), ContainerFilePath: "/etc/nats/nats-server.conf", FileMode: 0o644,
			}, configFile(base, "nats-cluster.conf")),
			testcontainers.WithCmd("nats-server", "--config", "/etc/nats/nats-cluster.conf"),
			testcontainers.WithWaitStrategy(wait.ForListeningPort("4222/tcp").WithStartupTimeout(30*time.Second)))
		testcontainers.CleanupContainer(tb, ctr)
		require.NoError(tb, err)
		c.nodes[name] = ctr
		addr, err := ctr.PortEndpoint(ctx, "4222/tcp", "nats")
		require.NoError(tb, err)
		c.urls = append(c.urls, addr)
	}
	c.Conn, err = nats.Connect(strings.Join(c.urls, ","), nats.IgnoreDiscoveredServers(),
		nats.UserInfo("iotctl", c.Password("iotctl")), nats.ReconnectWait(250*time.Millisecond))
	require.NoError(tb, err)
	tb.Cleanup(c.Conn.Close)
	c.JS, err = jetstream.New(c.Conn)
	require.NoError(tb, err)
	c.waitReady(tb)
	return c
}

func configDir(tb testing.TB) string {
	tb.Helper()
	dir, err := os.Getwd()
	require.NoError(tb, err)
	for dir != filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return filepath.Join(dir, "deploy", "nats")
		}
		dir = filepath.Dir(dir)
	}
	tb.Fatal("未找到仓库根目录")
	return ""
}

func configFile(base, name string) testcontainers.ContainerFile {
	return testcontainers.ContainerFile{
		HostFilePath: filepath.Join(base, name), ContainerFilePath: "/etc/nats/" + name, FileMode: 0o644,
	}
}

func credentials(tb testing.TB, conf []byte) (map[string]string, map[string]string) {
	tb.Helper()
	creds := map[string]string{}
	secrets := map[string]string{}
	pattern := regexp.MustCompile(`user:\s*([a-z0-9_-]+),\s*password:\s*\$(IOT_NATS_[A-Z0-9_]+_PASSWORD)`)
	for _, match := range pattern.FindAllStringSubmatch(string(conf), -1) {
		if _, ok := creds[match[2]]; !ok {
			creds[match[2]] = rand.Text()
		}
		secrets[match[1]] = creds[match[2]]
	}
	require.NotEmpty(tb, secrets["iotctl"])
	return creds, secrets
}

func (c *Cluster) waitReady(tb testing.TB) {
	tb.Helper()
	cfg := jetstream.StreamConfig{
		Name: "CLUSTER_PROBE", Subjects: []string{"test.cluster.ready"}, Storage: jetstream.FileStorage, Replicas: 3,
	}
	require.Eventually(tb, func() bool {
		ctx, cancel := context.WithTimeout(tb.Context(), 2*time.Second)
		defer cancel()
		stream, err := c.JS.CreateOrUpdateStream(ctx, cfg)
		if err != nil {
			return false
		}
		info, err := stream.Info(ctx)
		if err != nil || info.Cluster == nil || info.Cluster.Leader == "" || len(info.Cluster.Replicas) != 2 {
			return false
		}
		for _, peer := range info.Cluster.Replicas {
			if !peer.Current {
				return false
			}
		}
		return true
	}, 45*time.Second, 250*time.Millisecond, "NATS 三副本流未形成同步副本")
	require.NoError(tb, c.JS.DeleteStream(tb.Context(), cfg.Name))
}

// KillLeader 查找三副本流刚报告的 leader，向所属测试容器发送 SIGKILL 并检查实际的进程退出状态。
func (c *Cluster) KillLeader(ctx context.Context, stream string) (string, error) {
	s, err := c.JS.Stream(ctx, stream)
	if err != nil {
		return "", fmt.Errorf("读取流 %s: %w", stream, err)
	}
	info, err := s.Info(ctx)
	if err != nil {
		return "", fmt.Errorf("查询流 %s 的 leader: %w", stream, err)
	}
	if info.Cluster == nil || info.Cluster.Leader == "" || len(info.Cluster.Replicas) != 2 {
		return "", fmt.Errorf("流 %s 尚未形成三副本或没有 leader", stream)
	}
	name := info.Cluster.Leader
	ctr := c.nodes[name]
	if ctr == nil {
		return "", fmt.Errorf("流 %s 的 leader %q 不属于本次测试", stream, name)
	}
	cli, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return "", fmt.Errorf("连接测试容器运行时: %w", err)
	}
	_, killErr := cli.ContainerKill(ctx, ctr.GetContainerID(), client.ContainerKillOptions{Signal: "SIGKILL"})
	if err := errors.Join(killErr, cli.Close()); err != nil {
		return name, fmt.Errorf("终止 %s: %w", name, err)
	}
	state, err := ctr.State(ctx)
	if err != nil {
		return name, fmt.Errorf("查询 %s 退出状态: %w", name, err)
	}
	if state.Running || state.ExitCode != 137 {
		return name, fmt.Errorf("%s 未因 SIGKILL 退出，运行状态 %v，退出码 %d", name, state.Running, state.ExitCode)
	}
	return name, nil
}

// Restart 重新启动同一测试容器，保留其已有的 JetStream 存储。重新同步情况由各演练按流核对。
func (c *Cluster) Restart(ctx context.Context, node string) error {
	ctr := c.nodes[node]
	if ctr == nil {
		return fmt.Errorf("节点 %q 不属于本次测试", node)
	}
	if err := ctr.Start(ctx); err != nil {
		return fmt.Errorf("重启 %s: %w", node, err)
	}
	return nil
}
