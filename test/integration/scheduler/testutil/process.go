//go:build integration

package testutil

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/server"
)

const processFlag = "IOT_TEST_SCHEDULER_CHILD"

type addresses struct{ GRPC, Admin string }

func serve() error {
	var cfg conf.Config
	if err := gob.NewDecoder(os.Stdin).Decode(&cfg); err != nil {
		return fmt.Errorf("读取测试配置: %w", err)
	}
	ctx := context.Background()
	h, err := server.New(ctx, &cfg, app.WithLogWriter(os.Stderr))
	if err != nil {
		return err
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.Run(run) }()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for h.AdminAddr() == "" {
		select {
		case <-tick.C:
		case err := <-done:
			return err
		}
	}
	if err := gob.NewEncoder(os.Stdout).Encode(addresses{GRPC: h.GRPCAddr(), Admin: h.AdminAddr()}); err != nil {
		cancel()
		return errors.Join(err, <-done)
	}
	return <-done
}

// Node 是可独立终止的 scheduler 进程。两个数据库连接池与 NATS 都可单独注入网络故障。
type Node struct {
	ID                  string
	API                 schedulerv1.InternalServiceClient
	NATS, App, Platform *mqtest.Proxy
	admin               string
	cmd                 *exec.Cmd
	done                chan struct{}
	err                 error
	killed              bool
}

// Start 启动真实进程，每个进程使用一个 Go 调度线程。direct 为 true 时绕过按副本注入故障的额外代理。
func (f *Cluster) Start(t *testing.T, name string, direct bool) *Node {
	t.Helper()
	cfg := f.Config
	cfg.App.InstanceID = name
	n := &Node{ID: name, done: make(chan struct{})}
	if !direct {
		n.App = mqtest.NewProxy(t, host(t, cfg.DB.DSN))
		n.Platform = mqtest.NewProxy(t, host(t, cfg.DBPlatform.DSN))
		n.NATS = mqtest.NewProxy(t, host(t, cfg.NATS.Servers[0]))
		cfg.DB.DSN = redirect(t, cfg.DB.DSN, n.App.Addr())
		cfg.DBPlatform.DSN = redirect(t, cfg.DBPlatform.DSN, n.Platform.Addr())
		cfg.NATS.Servers = []string{"nats://" + n.NATS.Addr()}
	}
	var data bytes.Buffer
	require.NoError(t, gob.NewEncoder(&data).Encode(cfg))
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx := context.WithoutCancel(t.Context())
	n.cmd = exec.CommandContext(ctx, exe, "-test.run=^$") //nolint:gosec // G204：仅重启当前测试程序，无外部命令输入。
	n.cmd.Env = append(os.Environ(), processFlag+"=1", "GOMAXPROCS=1", "GORACE=atexit_sleep_ms=0")
	n.cmd.Stdin = &data
	n.cmd.Stderr = os.Stderr
	output, err := n.cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, n.cmd.Start())
	t.Cleanup(func() { n.Stop(t) })
	var addr addresses
	err = gob.NewDecoder(output).Decode(&addr)
	go func() { n.err = n.cmd.Wait(); close(n.done) }()
	require.NoError(t, err)
	n.admin = addr.Admin
	cfgClient := grpcx.DefaultClientConfig(addr.GRPC)
	cfgClient.Timeout = time.Second
	cfgClient.MaxAttempts = 1
	conn, err := grpcx.Dial(cfgClient, f.Tokens)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	n.API = schedulerv1.NewInternalServiceClient(conn)
	require.Eventually(t, func() bool { return n.Ready(t.Context()) }, 10*time.Second, 100*time.Millisecond)
	return n
}

func (n *Node) get(ctx context.Context, path string) (string, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+n.admin+path, http.NoBody)
	if err != nil {
		return "", false
	}
	res, err := (&http.Client{Timeout: time.Second}).Do(req)
	if err != nil {
		return "", false
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	return string(body), err == nil && res.StatusCode == http.StatusOK
}

// AdminAddr 返回仅监听回环接口的本进程管理地址。
func (n *Node) AdminAddr() string { return n.admin }

// Ready 返回该进程的真实就绪检查结果。
func (n *Node) Ready(ctx context.Context) bool { _, ok := n.get(ctx, "/readyz"); return ok }

// Metric 读取单一指标，包含标签时按完整的 Prometheus 文本键匹配。
func (n *Node) Metric(ctx context.Context, name string) (float64, bool) {
	snapshot, ok := n.Snapshot(ctx, name)
	return snapshot[name], ok
}

// Snapshot 一次抓取给定的无空格文本键，适用于同时核对直方图的多个桶。
func (n *Node) Snapshot(ctx context.Context, names ...string) (map[string]float64, bool) {
	body, ok := n.get(ctx, "/metrics")
	if !ok {
		return nil, false
	}
	wanted := make(map[string]bool, len(names))
	for _, key := range names {
		wanted[key] = true
	}
	got := make(map[string]float64, len(names))
	for line := range strings.SplitSeq(body, "\n") {
		key, value, found := strings.Cut(line, " ")
		if !found || !wanted[key] {
			continue
		}
		var x float64
		if _, err := fmt.Sscan(value, &x); err != nil {
			return nil, false
		}
		got[key] = x
	}
	return got, len(got) == len(wanted)
}

// Stop 发送正常退出信号并等待应用释放租约和连接。
func (n *Node) Stop(t *testing.T) {
	t.Helper()
	select {
	case <-n.done:
		if !n.killed {
			require.NoError(t, n.err)
		}
		return
	default:
	}
	err := n.cmd.Process.Signal(os.Interrupt)
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Error(err)
	}
	select {
	case <-n.done:
		require.NoError(t, n.err)
	case <-time.After(20 * time.Second):
		_ = n.cmd.Process.Kill()
		<-n.done
		t.Fatal("scheduler 优雅退出超时")
	}
}

// Kill 对当前测试自己的子进程发送 SIGKILL，禁止其执行任何正常释放逻辑。
func (n *Node) Kill(t *testing.T) {
	t.Helper()
	require.NoError(t, n.cmd.Process.Kill())
	n.killed = true
	<-n.done
	var exit *exec.ExitError
	require.ErrorAs(t, n.err, &exit)
	require.Equal(t, -1, exit.ExitCode())
}
