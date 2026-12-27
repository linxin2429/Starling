package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
)

// TestMain 在子进程模式下模拟异常，或执行真实的受限循环。-race 的影子内存不能计入 RLIMIT_DATA。
func TestMain(m *testing.M) {
	if len(os.Args) < 2 || os.Args[1] != "worker" {
		os.Exit(m.Run())
	}
	if os.Getenv("IOT_SCRIPT_NOT_INHERITED") != "" || os.Getenv("GOMAXPROCS") != "2" || os.Getenv("TZ") != "UTC" ||
		os.Getenv("GOTRACEBACK") != "none" || os.Getenv("GOMEMLIMIT") != "201326592" {
		os.Exit(3)
	}
	mode := filepath.Base(os.Args[0])
	switch mode {
	case "bad-version":
		_ = (frame.Frame{Kind: frame.Ready, Body: []byte("other")}).Write(os.Stdout)
	case "malformed", "memory", "crash":
		_ = (frame.Frame{Kind: frame.Ready, Body: []byte(buildinfo.Version)}).Write(os.Stdout)
		_, _ = frame.Read(os.Stdin)
		switch mode {
		case "malformed":
			_, _ = os.Stdout.Write([]byte{byte(frame.Loaded), 255, 255, 255, 255})
		case "memory":
			_, _ = os.Stderr.WriteString("fatal error: runtime: out of memory\nstack trace...\n")
		default:
			_, _ = os.Stderr.WriteString("panic: runtime error: invalid memory address\nstack trace...\n")
		}
		// race 运行时退出前额外等待一秒，先显式关闭管道以模拟真实的异常退出。
		_ = os.Stdout.Close()
	case "hung":
		_, _ = io.Copy(io.Discard, os.Stdin)
	case "third":
		_ = serveUntilExit()
	default:
		if err := runTestWorker(); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	os.Exit(0)
}

type observations struct {
	busy   atomic.Int64
	fail   atomic.Int64
	mu     sync.Mutex
	exits  map[string]int
	detail map[string][]slog.Attr
}

func (m *observations) WorkerBusy(d int)        { m.busy.Add(int64(d)) }
func (m *observations) WorkerStartFailed(error) { m.fail.Add(1) }
func (m *observations) WorkerExit(_ biz.Key, _ biz.Function, reason string, detail ...slog.Attr) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.exits == nil {
		m.exits, m.detail = map[string]int{}, map[string][]slog.Attr{}
	}
	m.exits[reason]++
	m.detail[reason] = detail
}

func (m *observations) last(reason string) []slog.Attr {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.detail[reason]
}

func (m *observations) count(reason string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.exits[reason]
}

func opts(t *testing.T, mode string) (Options, *observations) {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), mode)
	require.NoError(t, os.Symlink(exe, file))
	m := &observations{}
	return Options{
		Clock: clock.Real(), Executable: file, Slots: 1, Observer: m, MemoryLimit: 256 << 20,
		DataSize: func(int) (uint64, error) { return 100 << 20, nil },
	}, m
}

func testPool(t *testing.T, cfg Options) *Pool {
	t.Helper()
	p, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 3*time.Second)
		defer cancel()
		assert.NoError(t, p.Close(ctx))
	})
	return p
}

func acquire(t *testing.T, p *Pool) *session {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := p.Acquire(ctx, biz.Key{Version: 1}, biz.Decode)
	require.NoError(t, err)
	require.IsType(t, (*session)(nil), s)
	result, _ := s.(*session)
	return result
}

func release(t *testing.T, s *session) {
	t.Helper()
	done := make(chan struct{})
	s.Release(func() { close(done) })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("执行槽位没有归还")
	}
}

func TestRoundTrip(t *testing.T) {
	t.Setenv("IOT_SCRIPT_NOT_INHERITED", "do-not-propagate")
	cfg, m := opts(t, "normal")
	p := testPool(t, cfg)
	require.NoError(t, p.Ready(t.Context()))
	s := acquire(t, p)
	require.Equal(t, int64(1), m.busy.Load())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := p.Acquire(ctx, biz.Key{}, biz.Decode)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, s.Load(t.Context(), nil, biz.Source{Code: "const rawDataToProtocol=(b)=>[b.length]"}))
	res, err := s.Run(t.Context(), biz.Decode, biz.Input{Data: []byte{1}}, nil)
	require.NoError(t, err)
	assert.Equal(t, biz.OK, res.Status)
	assert.Equal(t, "[1]", string(res.Data))
	assert.Greater(t, s.Used(), time.Duration(0))
	err = s.Load(t.Context(), nil, biz.Source{Code: "let user_secret = ;"})
	ce, ok := errors.AsType[*biz.CompileError](err)
	require.True(t, ok)
	assert.False(t, ce.Resource)
	require.NotContains(t, ce.Message, "user_secret")
	release(t, s)
	require.Zero(t, m.busy.Load())
	require.NoError(t, p.Close(t.Context()))
	require.Error(t, p.Ready(t.Context()))
	_, err = p.Acquire(t.Context(), biz.Key{}, biz.Decode)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

// 空闲的子进程不能有线程停在标准输入的 read 系统调用中，否则 GC 可能一直等不到该线程占有的 P（golang/go#81759）。
func TestIdleWorkerWaitsInPoller(t *testing.T) {
	cfg, _ := opts(t, "normal")
	p := testPool(t, cfg)
	s := acquire(t, p)
	defer release(t, s)
	blocked := fmt.Sprintf("%d 0x%x ", unix.SYS_READ, unix.Stdin)
	require.Eventually(t, func() bool {
		calls, err := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/syscall", s.proc.pid))
		if err != nil || len(calls) == 0 {
			return false
		}
		polling := false
		for _, file := range calls {
			call, err := os.ReadFile(file)
			if err != nil || strings.HasPrefix(string(call), blocked) {
				return false
			}
			polling = polling || strings.HasPrefix(string(call), fmt.Sprintf("%d ", unix.SYS_EPOLL_PWAIT))
		}
		return polling
	}, 5*time.Second, 5*time.Millisecond)
}

func TestStartErrorAndUnexpectedFrame(t *testing.T) {
	_, err := Open(t.Context(), Options{})
	require.Error(t, err)
	cfg, _ := opts(t, "bad-version")
	_, err = Open(t.Context(), cfg)
	require.ErrorContains(t, err, "版本")
	cfg, _ = opts(t, "hung")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = Open(ctx, cfg)
	require.ErrorIs(t, err, context.Canceled)
	for _, mode := range []string{"malformed", "memory", "crash"} {
		t.Run(mode, func(t *testing.T) {
			cfg, m := opts(t, mode)
			p := testPool(t, cfg)
			s := acquire(t, p)
			err := s.Load(t.Context(), nil, biz.Source{Code: "var x=1"})
			ce, ok := errors.AsType[*biz.CompileError](err)
			require.True(t, ok)
			assert.True(t, ce.Resource)
			want := mode
			if want == "malformed" {
				want = "crash"
			}
			assert.Equal(t, want, ce.Reason)
			assert.Equal(t, 1, m.count(want))
			release(t, s)
		})
	}
}

func TestIdleExitAndReadiness(t *testing.T) {
	cfg, m := opts(t, "available")
	p := testPool(t, cfg)
	s := acquire(t, p)
	old := s.proc
	release(t, s)
	require.NoError(t, os.Remove(cfg.Executable))
	require.NoError(t, unix.Kill(old.pid, unix.SIGKILL))
	require.Eventually(t, func() bool { return p.Ready(t.Context()) != nil }, 5*time.Second, 5*time.Millisecond)
	assert.GreaterOrEqual(t, m.fail.Load(), int64(3))
	assert.Equal(t, 1, m.count("crash"))
	exe, err := os.Executable()
	require.NoError(t, err)
	require.NoError(t, os.Symlink(exe, cfg.Executable))
	require.Eventually(t, func() bool { return p.Ready(t.Context()) == nil }, 5*time.Second, 5*time.Millisecond)
	s = acquire(t, p)
	assert.NotEqual(t, old.pid, s.proc.pid)
	release(t, s)
}

func TestRecycle(t *testing.T) {
	cfg, m := opts(t, "normal")
	var size atomic.Uint64
	cfg.DataSize = func(int) (uint64, error) { return size.Load(), nil }
	p := testPool(t, cfg)
	s := acquire(t, p)
	old := s.proc
	size.Store(cfg.MemoryLimit / 2)
	release(t, s)
	s = acquire(t, p)
	require.Same(t, old, s.proc)
	size.Add(1)
	release(t, s)
	assert.True(t, old.dead())
	s = acquire(t, p)
	require.NotSame(t, old, s.proc)
	assert.Equal(t, 1, m.count("recycle"))
	require.NoError(t, os.Remove(cfg.Executable))
	release(t, s)
	assert.Positive(t, m.fail.Load())
}

func TestTimeoutAndReplacement(t *testing.T) {
	cfg, m := opts(t, "normal")
	p := testPool(t, cfg)
	s := acquire(t, p)
	old := s.proc
	require.NoError(t, s.Load(t.Context(), &s.key, biz.Source{Code: `
function rawDataToProtocol(b) {
    if(b[0]) Array.prototype.indexOf.call({length: 300000000}, 1);
    return [123];
}`}))
	r, err := s.Run(t.Context(), biz.Decode, biz.Input{Data: []byte{1}}, nil)
	require.NoError(t, err)
	assert.Equal(t, biz.Timeout, r.Status)
	assert.True(t, old.dead())
	detail := m.last(biz.ReasonTimeout)
	require.Len(t, detail, 2)
	assert.Equal(t, "elapsed_ms", detail[0].Key)
	assert.Equal(t, "cpu_ms", detail[1].Key)
	assert.GreaterOrEqual(t, detail[0].Value.Float64(), 100.0)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r, err = s.Run(ctx, biz.Decode, biz.Input{}, nil)
	require.NoError(t, err)
	assert.Equal(t, biz.OK, r.Status)
	assert.Equal(t, "[123]", string(r.Data))
	assert.NotSame(t, old, s.proc)
	assert.Equal(t, 1, m.count("timeout"))
	release(t, s)
}

func TestDeadlineExtension(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		elapsed, used, limit, want time.Duration
	}{
		{"执行到期", 100, 50, 50, 0},
		{"执行争用", 100, 30, 50, 20},
		{"草稿争用", 50, 21, 50, 29},
		{"编译争用", 100, 22, 100, 78},
		{"编译到期", 102, 101, 100, 0},
		{"剩余墙钟不足", 246, 0, 100, 4},
		{"墙钟到期", 250, 10, 100, 0},
		{"延迟调度", 261, 15, 50, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := extension(tc.elapsed*time.Millisecond, tc.used*time.Millisecond, tc.limit*time.Millisecond)
			require.Equal(t, tc.want*time.Millisecond, got)
		})
	}
}

func TestEffectiveTime(t *testing.T) {
	const ms = time.Millisecond
	require.Equal(t, 3*ms, effective(frame.Timing{CPU: 3 * ms, Wall: 80 * ms}, biz.ExecutionTime))
	require.Equal(t, 4*ms, effective(frame.Timing{CPU: 9 * ms, Wall: 4 * ms}, biz.ExecutionTime))
	require.Equal(t, biz.ExecutionTime, effective(frame.Timing{CPU: 56 * ms, Wall: 90 * ms}, biz.ExecutionTime))
}

// gate 使请求写入一直阻塞到放行，用来模拟父进程的读协程迟迟得不到调度。
type gate chan struct{}

func (g gate) Write(b []byte) (int, error) { <-g; return len(b), nil }
func (gate) Close() error                  { return nil }

// 到达墙钟上限时响应已在管道中，即使读协程还没有运行，也要返回该响应而不是判为超时。
func TestArrivedResponse(t *testing.T) {
	out, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, errors.Join(out.Close(), w.Close())) })
	clk, blocked := clock.NewFake(time.Unix(1000, 0)), make(gate)
	p := &child{pid: os.Getpid(), clk: clk, in: blocked, out: out, exited: make(chan struct{})}
	require.False(t, p.arrived())
	want := biz.Result{Status: biz.OK, Data: []byte("[1]")}
	require.NoError(t, frame.NewResult(frame.Timing{Wall: time.Millisecond, CPU: time.Millisecond}, want).Write(w))
	require.True(t, p.arrived())

	done := make(chan reply, 1)
	go func() {
		done <- p.exchange(t.Context(), frame.NewRun(biz.Decode, biz.Input{}), frame.Result, biz.HardTimeout, biz.ExecutionTime)
	}()
	waiting := func() bool { return clk.Waiters() == 1 }
	require.Eventually(t, waiting, 5*time.Second, time.Millisecond)
	clk.Advance(biz.MaxWallTime)
	require.Eventually(t, waiting, 5*time.Second, time.Millisecond)
	close(blocked)
	r := <-done
	require.NoError(t, r.err)
	require.Empty(t, r.failure)
	require.Equal(t, "[1]", string(r.result.Data))
}

func TestFailureMapping(t *testing.T) {
	for _, line := range []string{"fatal error: runtime: out of memory", "fatal error: runtime: cannot allocate memory", "fatal error: out of memory allocating heap arena metadata", "SIGSEGV: segmentation violation"} {
		var b firstLine
		_, err := b.Write([]byte(line[:7]))
		require.NoError(t, err)
		_, err = b.Write([]byte(line[7:] + "\nprivate"))
		require.NoError(t, err)
		assert.Equal(t, line, string(b.text))
		assert.Equal(t, "memory", b.failure())
	}
	var b firstLine
	_, _ = b.Write([]byte(strings.Repeat("a", 300)))
	_, _ = b.Write([]byte("out of memory"))
	assert.Len(t, b.text, 200)
	assert.Equal(t, "crash", b.failure())
	assert.Equal(t, "脚本编译超时", failureMessage(biz.ReasonTimeout, true))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.ErrorIs(t, interrupted(ctx, time.Millisecond, 0, biz.ExecutionTime).err, context.Canceled)
	assert.ErrorIs(t, interrupted(t.Context(), time.Millisecond, 0, biz.ExecutionTime).err, biz.ErrUnavailable)
	assert.NoError(t, interrupted(t.Context(), biz.MaxWallTime, 0, biz.ExecutionTime).err)
}
