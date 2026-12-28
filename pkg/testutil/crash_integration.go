//go:build integration

package testutil

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

const (
	crashChildEnv = "STARLING_TEST_CRASH_CHILD"
	crashTimeout  = 90 * time.Second
	crashLimit    = 1 << 20
)

// CrashProcess 持有一个专属的本地测试子进程。由启动它的测试顺序调用 Ready、Wait 与 Kill。
type CrashProcess struct {
	cmd                 *exec.Cmd
	to, from            *os.File
	decoder             *json.Decoder
	point               string
	ready, hit, stopped bool
}

type crashEvent struct {
	PID   int
	Point string
	Proof json.RawMessage
}

// IsCrashChild 供 TestMain 选择子进程分支，避免子进程再次建立独立测试依赖。
func IsCrashChild() bool { return os.Getenv(crashChildEnv) != "" }

// StartCrash 只运行当前测试二进制中的一个具名顶层测试。子进程仅继承基础运行设置，
// 通过标准输入的专用管道读取临时配置，用额外的匿名管道返回证明，标准输出及错误均丢弃。
func StartCrash(t *testing.T, childTest, point string, input any) *CrashProcess {
	t.Helper()
	require.False(t, IsCrashChild(), "禁止嵌套创建断点子进程")
	require.True(t, strings.HasPrefix(childTest, "Test") && !strings.Contains(childTest, "/"))
	require.NotEmpty(t, point)
	exe, err := os.Executable()
	require.NoError(t, err)
	reader, to, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, to.Close()) })
	from, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(errors.Join(err, reader.Close()))
	}
	t.Cleanup(func() { require.NoError(t, from.Close()) })
	cmd := exec.CommandContext(t.Context(), exe, //nolint:gosec // G204，仅当前测试程序和精确转义的测试名。
		"-test.run=^"+regexp.QuoteMeta(childTest)+"$", "-test.count=1", "-test.timeout=3m")
	cmd.Stdin = reader
	cmd.ExtraFiles = []*os.File{writer}
	cmd.Env = []string{crashChildEnv + "=" + childTest, "GORACE=halt_on_error=1"}
	for _, key := range []string{"HOME", "PATH", "TMPDIR", "GOMAXPROCS", "LANG"} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	err = cmd.Start()
	// 写入首帧之前关闭父进程中多余的管端。否则子进程提前退出时，大帧可能等到超时才知道没有读者。
	closeErr := errors.Join(reader.Close(), writer.Close())
	require.NoError(t, err)
	p := &CrashProcess{cmd: cmd, to: to, from: from, decoder: json.NewDecoder(from), point: point}
	t.Cleanup(func() {
		if !p.stopped {
			killErr := cmd.Process.Kill()
			waitErr := cmd.Wait()
			t.Errorf("断点 %q 未完成退出核验，清理测试子进程 %d，结果 %v", point, cmd.Process.Pid, errors.Join(killErr, waitErr))
		}
	})
	require.NoError(t, closeErr)
	p.send(t, input)
	return p
}

func (p *CrashProcess) send(t *testing.T, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil || len(data) > crashLimit {
		t.Fatal("测试子进程输入无法编码或超过大小限制")
	}
	require.NoError(t, p.to.SetWriteDeadline(clock.Real().Now().Add(crashTimeout)))
	_, err = p.to.Write(append(data, '\n'))
	require.NoError(t, err)
}

func (p *CrashProcess) receive(t *testing.T, point string, proof any) {
	t.Helper()
	require.False(t, p.hit || p.stopped)
	require.NoError(t, p.from.SetReadDeadline(clock.Real().Now().Add(crashTimeout)))
	var e crashEvent
	if err := p.decoder.Decode(&e); err != nil {
		t.Fatalf("测试子进程 %d 未返回断点 %q 证明，EOF=%t，超时=%t", p.cmd.Process.Pid, point,
			errors.Is(err, io.EOF), errors.Is(err, os.ErrDeadlineExceeded))
	}
	require.Equal(t, p.cmd.Process.Pid, e.PID)
	require.Equal(t, point, e.Point, "实际断点必须与父进程要求一致")
	if proof != nil && (string(e.Proof) == "null" || json.Unmarshal(e.Proof, proof) != nil) {
		t.Fatalf("断点 %q 缺少有效的到达证明", point)
	}
}

// Ready 等待子进程的预备信号。仅在调用 CrashReady 时使用。
func (p *CrashProcess) Ready(t *testing.T, proof any) {
	t.Helper()
	require.False(t, p.ready)
	p.receive(t, "", proof)
	p.ready = true
}

// Resume 向在 CrashResume 处等待的子进程继续传递一次本轮临时输入。
func (p *CrashProcess) Resume(t *testing.T, input any) {
	t.Helper()
	require.True(t, p.ready && !p.hit && !p.stopped)
	p.send(t, input)
	p.ready = false
}

// Wait 等待指定断点的到达证明。子进程在命中点保持阻塞，直到 Kill。
func (p *CrashProcess) Wait(t *testing.T, proof any) {
	t.Helper()
	p.receive(t, p.point, proof)
	p.hit = true
	t.Logf("测试子进程 %d 到达断点 %s", p.cmd.Process.Pid, p.point)
}

// Kill 仅在确认命中断点后终止本测试自己的子进程，并验证其确实因 SIGKILL 退出。
func (p *CrashProcess) Kill(t *testing.T) {
	t.Helper()
	require.True(t, p.hit && !p.stopped)
	require.NoError(t, p.cmd.Process.Kill())
	err := p.cmd.Wait()
	p.stopped = true
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok && status.Signaled() && status.Signal() == syscall.SIGKILL, "实际退出状态 %v", exit)
	t.Logf("测试子进程 %d 在 %s 因 SIGKILL 退出", p.cmd.Process.Pid, p.point)
}

// CrashAt 启动子进程，核对指定断点的证明，终止并确认退出后返回。
func CrashAt(t *testing.T, childTest, point string, input, proof any) {
	t.Helper()
	p := StartCrash(t, childTest, point, input)
	p.Wait(t, proof)
	p.Kill(t)
}
