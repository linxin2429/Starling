//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/gob"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/conf"
)

const crashChildEnv = "STARLING_TEST_COMMAND_CHILD"

type crashReady struct {
	Token, Address string
	PID, Parent    int
}

// 子进程运行完整服务。配置和测试凭据只通过 stdin 传入，文件描述符 3 专用于就绪握手。
func runCrashChild(t *testing.T, token string) {
	t.Helper()
	var cfg conf.Config
	require.NoError(t, gob.NewDecoder(os.Stdin).Decode(&cfg))
	require.NoError(t, cfg.Validate())
	ctx, cancel := context.WithCancel(t.Context())
	var group sync.WaitGroup
	defer group.Wait()
	defer cancel()
	h, err := New(ctx, &cfg, app.WithoutDefaultLogger())
	require.NoError(t, err)
	done := make(chan error, 1)
	group.Go(func() { done <- h.Run(ctx) })
	require.Eventually(t, func() bool { return ready(ctx, h) }, 20*time.Second, 25*time.Millisecond)
	pipe := os.NewFile(3, "command-ready")
	require.NotNil(t, pipe)
	require.NoError(t, gob.NewEncoder(pipe).Encode(crashReady{
		Token: token, Address: h.GRPCAddr(), PID: os.Getpid(), Parent: os.Getppid(),
	}))
	require.NoError(t, pipe.Close())
	require.NoError(t, <-done)
}

type crashProcess struct {
	cmd *exec.Cmd
	pid int
}

func (r *crashRig) start(t *testing.T) *crashProcess {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	var config, output bytes.Buffer
	require.NoError(t, gob.NewEncoder(&config).Encode(r.cfg))
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	defer reader.Close()
	token := idgen.NewString()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCommandCrashRecovery$", "-test.timeout=4m")
	cmd.Env = append(os.Environ(), crashChildEnv+"="+token)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = &config, &output, &output
	cmd.ExtraFiles = []*os.File{writer}
	cmd.WaitDelay = 5 * time.Second
	t.Cleanup(func() {
		cancel()
		if cmd.Process != nil && cmd.ProcessState == nil {
			_ = cmd.Wait() // 断言失败时也要回收本次 Start 出来的进程。
		}
		if t.Failed() {
			t.Logf("command 子进程输出 %s", output.String())
		}
	})
	startErr := cmd.Start()
	closeErr := writer.Close()
	require.NoError(t, startErr)
	require.NoError(t, closeErr)
	require.NoError(t, reader.SetReadDeadline(clock.Real().Now().Add(25*time.Second)))
	var msg crashReady
	require.NoError(t, gob.NewDecoder(reader).Decode(&msg))
	require.Equal(t, token, msg.Token)
	require.Equal(t, os.Getpid(), msg.Parent)
	require.Greater(t, msg.PID, 1)
	require.NotEqual(t, os.Getpid(), msg.PID)
	require.Equal(t, cmd.Process.Pid, msg.PID)
	client := grpcx.DefaultClientConfig(msg.Address)
	client.MaxAttempts, client.Timeout = 1, 15*time.Second
	conn, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	r.commands = commandv1.NewCommandServiceClient(conn)
	return &crashProcess{cmd: cmd, pid: msg.PID}
}

// 只向握手确认过的子进程句柄发信号。Wait 的退出原因必须是 SIGKILL，不能把意外崩溃算作故障注入成功。
func (p *crashProcess) stop(t *testing.T, signal syscall.Signal) {
	t.Helper()
	require.Nil(t, p.cmd.ProcessState)
	require.Equal(t, p.pid, p.cmd.Process.Pid)
	require.NoError(t, p.cmd.Process.Signal(signal))
	err := p.cmd.Wait()
	if signal == syscall.SIGTERM {
		require.NoError(t, err)
		return
	}
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok && status.Signaled())
	require.Equal(t, syscall.SIGKILL, status.Signal())
	t.Logf("已确认 command 子进程 %d 因 SIGKILL 退出", p.pid)
}
