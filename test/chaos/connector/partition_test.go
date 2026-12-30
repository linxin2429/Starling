//go:build e2e

package connector_test

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/test/load/connector"
	mqttspike "github.com/linxin2429/Starling/test/spike/mqtt"
)

// 仅给临时接入节点配置 TCP 转发器，现有节点和其他服务始终直连原 Valkey。
type isolated struct {
	node           connector.Node
	project, label string
}

func ports(t *testing.T) [3]string {
	t.Helper()
	var out [3]string
	var bound [3]net.Listener
	defer func() {
		for _, listener := range bound {
			if listener != nil {
				_ = listener.Close()
			}
		}
	}()
	for i := range out {
		listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		bound[i] = listener
		out[i] = listener.Addr().String()
	}
	return out
}

func (v isolated) docker(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Dir = os.Getenv("IOT_LOAD_ROOT")
	cmd.Env = append(os.Environ(), "COMPOSE_PROJECT_NAME="+v.project)
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

// containerID 只选择当前测试随机标签、当前项目、当前 Compose 服务的唯一完整 ID。
func (v isolated) containerID(ctx context.Context) (string, error) {
	id, err := v.docker(ctx, "ps", "--quiet", "--no-trunc",
		"--filter", "label=com.docker.compose.project="+v.project,
		"--filter", "label=com.docker.compose.service=connector-load-1",
		"--filter", "label=starling.c11.run="+v.label)
	if err != nil {
		return "", err
	}
	if id != "" && !regexp.MustCompile("^[0-9a-f]{64}$").MatchString(id) {
		return "", errors.New("临时接入节点 ID 无效或不唯一")
	}
	return id, nil
}

func temporaryNode(t *testing.T, proxy string, density bool) isolated {
	t.Helper()
	ctx := t.Context()
	project := os.Getenv("IOT_LOAD_PROJECT")
	require.Regexp(t, `^starling-load(-[a-z0-9_-]+)?$`, project)
	require.NotEqual(t, os.Getenv("IOT_DAILY_PROJECT"), project)
	addresses := ports(t)
	node, err := connector.NewNode("connector-c11", addresses[0], addresses[1])
	require.NoError(t, err)
	v := isolated{node: node, project: project, label: idgen.Compact(idgen.New())}
	t.Cleanup(func() {
		recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		id, err := v.containerID(recovery)
		require.NoError(t, err)
		if id != "" {
			_, err = v.docker(recovery, "stop", "--time=5", id)
			if err != nil {
				current, e := v.containerID(recovery)
				require.NoError(t, e)
				require.Empty(t, current, "临时节点清理失败: %v", err)
			}
		}
	})
	dir := filepath.Join("deploy", "compose")
	args := []string{
		"compose", "-p", project, "--project-directory", dir,
		"-f", filepath.Join(dir, "docker-compose.yaml"), "-f", filepath.Join(dir, "docker-compose.load.yaml"),
	}
	if density {
		args = append(args, "-f", filepath.Join(dir, "docker-compose.density.yaml"))
	}
	args = append(args,
		"--profile", "infra", "--profile", "observability", "--profile", "demo",
		"run", "--rm", "--no-deps", "--detach", "--label", "starling.c11.run="+v.label,
		"-e", "IOT_CONNECTOR_NODE__NAME="+node.Service,
		"-e", "IOT_CONNECTOR_MQTT__TCP_ADDR="+node.Address,
		"-e", "IOT_CONNECTOR_APP__ADMIN__ADDR="+addresses[1],
		"-e", "IOT_CONNECTOR_GRPC__ADDR="+addresses[2],
		"-e", "IOT_CONNECTOR_CACHE__ADDRS="+proxy, "connector-load-1")
	_, err = v.docker(ctx, args...)
	require.NoError(t, err)
	id, err := v.containerID(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, id)
	// 节点先开放管理端口，登记租约并订阅后才监听 MQTT。
	require.Eventually(t, func() bool {
		if _, err := node.Metrics(ctx); err != nil {
			return false
		}
		conn, err := new(net.Dialer).DialContext(ctx, "tcp", node.Address)
		return err == nil && conn.Close() == nil
	}, time.Minute, 500*time.Millisecond)
	return v
}

func TestValkeyPartition(t *testing.T) {
	l := prepare(t)
	port, err := connector.Port("IOT_VALKEY_PORT", 6379)
	require.NoError(t, err)
	for i, mode := range []string{"restore", "kill"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			proxy, err := mqttspike.NewFaultProxy(ctx, "127.0.0.1:"+port)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, proxy.Close()) })
			v := temporaryNode(t, proxy.Addr(), false)
			_ = l.open(ctx, t, v.node, 40+i)
			d := l.devices[40+i]
			old := l.session(t, d)
			require.True(t, strings.HasPrefix(old.Node, v.node.Service+"-"))
			start, err := v.node.Metrics(ctx)
			require.NoError(t, err)
			proxy.SetMode(mqttspike.FaultBlackhole)
			healthy := l.open(ctx, t, l.nodes[0], 50+i)
			require.NoError(t, healthy.Publish(ctx, 1))
			require.NoError(t, healthy.Ack(ctx, 1))
			l.awaitReaped(ctx, t, d, old)
			id, err := v.containerID(ctx)
			require.NoError(t, err)
			require.NotEmpty(t, id, "隔离期间应由其余节点回收租约")
			proxy.SetMode(mqttspike.FaultPass)
			if mode == "kill" {
				_, err = v.docker(ctx, "kill", "--signal=KILL", id)
				require.NoError(t, err)
			}
			until := time.Now().Add(time.Minute)
			for {
				n, err := l.db.Exists(ctx, session.Key(d.ProductKey, d.Name), session.NodeSessionsKey(old.Node)).Result()
				require.NoError(t, err)
				require.Zero(t, n, "恢复后旧节点重新写入了会话")
				score, err := l.db.ZScore(ctx, session.NodeIndexKey(), old.Node).Result()
				require.ErrorIs(t, err, redis.Nil, "旧节点不得重建索引，得分 %v", score)
				if m, err := v.node.Metrics(ctx); err == nil {
					require.Equal(t, start.Restored, m.Restored)
				}
				current, err := v.containerID(ctx)
				require.NoError(t, err)
				if current == "" {
					break
				}
				require.True(t, time.Now().Before(until), "被回收的节点 %s 未退出", old.Node)
				require.NoError(t, wait(ctx, 250*time.Millisecond))
			}
			require.NoError(t, healthy.Ping(ctx))
		})
	}
}
