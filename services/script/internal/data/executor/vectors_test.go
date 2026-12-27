//go:build scriptvectors

package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
	"github.com/linxin2429/Starling/services/script/internal/data/process"
	"github.com/linxin2429/Starling/services/script/internal/data/sandbox"
)

const repeats = 20

func runTestWorker() error {
	limit, err := strconv.ParseUint(strings.TrimPrefix(os.Args[2], "--memory-limit-bytes="), 10, 64)
	if err != nil {
		return err
	}
	if err := process.LimitData(limit); err != nil {
		return err
	}
	in, err := process.PollableInput(unix.Stdin)
	if err != nil {
		return err
	}
	return sandbox.Serve(in, os.Stdout, func() { os.Exit(0) })
}

func vectorPool(t *testing.T, slots int) (*Pool, *observations) {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	m := &observations{}
	return testPool(t, Options{Clock: clock.Real(), Executable: exe, Slots: slots, Observer: m, MemoryLimit: 256 << 20}), m
}

func TestSandboxVectors(t *testing.T) {
	require.NotZero(t, os.Geteuid())
	pid := os.Getpid()
	t.Run("limit", testLimit)
	t.Run("parentEOF", testParentEOF)
	t.Run("execution", testExecutionVectors)
	t.Run("compilation", testCompileVectors)
	t.Run("recycle", testRecycleVectors)
	t.Run("pressure", testPressure)
	require.Equal(t, pid, os.Getpid())
}

func testLimit(t *testing.T) {
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), exe, "worker", "--memory-limit-bytes=1")
	cmd.Env = []string{"TZ=UTC", "GOMEMLIMIT=201326592", "GOMAXPROCS=2", "GOTRACEBACK=none"}
	logs, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(logs), "内存限制")
	p, _ := vectorPool(t, 1)
	s := acquire(t, p)
	defer release(t, s)
	// 从父进程核验 READY 之后的内核限制，确认它们已经生效且不能再被子进程调高。
	var data, space unix.Rlimit
	require.NoError(t, unix.Prlimit(s.proc.pid, unix.RLIMIT_DATA, nil, &data))
	require.Equal(t, uint64(256<<20), data.Cur)
	require.Equal(t, data.Cur, data.Max)
	require.NoError(t, unix.Prlimit(s.proc.pid, unix.RLIMIT_AS, nil, &space))
	require.Equal(t, space.Cur, space.Max)
	require.NotEqual(t, ^uint64(0), space.Cur)
	env, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", s.proc.pid))
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"TZ=UTC", "GOMEMLIMIT=201326592", "GOMAXPROCS=2", "GOTRACEBACK=none", "GOGC=400"},
		strings.Split(strings.TrimRight(string(env), "\x00"), "\x00"))
}

// 模拟服务进程在原生函数仍未返回时退出。这里直接操作管道，避免父进程的超时终止掩盖 EOF 处理错误。
func testParentEOF(t *testing.T) {
	exe, err := os.Executable()
	require.NoError(t, err)
	w, err := launch(t.Context(), Options{Clock: clock.Real(), Executable: exe, MemoryLimit: 256 << 20})
	require.NoError(t, err)
	defer w.stop(false)
	src := biz.Source{Code: "function rawDataToProtocol(){new Array(4294967295).forEach(function(){});return [0]}"}
	r := w.roundTrip(frame.NewLoad(nil, src), frame.Loaded)
	require.NoError(t, r.err)
	require.Empty(t, r.result.Message)
	base, err := process.CPU(w.pid)
	require.NoError(t, err)
	// 提前送入的输入排满队列时，子进程仍要能发现管道关闭。
	require.NoError(t, w.write(biz.Decode, make([]biz.Input, 1+frame.MaxAhead)))
	require.Eventually(t, func() bool {
		now, err := process.CPU(w.pid)
		return err == nil && now-base >= 5*time.Millisecond
	}, time.Second, time.Millisecond)
	require.NoError(t, w.in.Close())
	select {
	case <-w.exited:
		require.NoError(t, w.exitErr)
	case <-w.clk.After(time.Second):
		t.Fatal("父进程关闭输入管道后执行子进程未退出")
	}
	_, err = frame.Read(w.out)
	require.ErrorIs(t, err, io.EOF)
}

type vectorTimes struct {
	peak time.Duration
	over int
}

func (v *vectorTimes) record(t *testing.T, elapsed time.Duration) {
	t.Helper()
	const tolerance = 10 * time.Millisecond
	v.peak = max(v.peak, elapsed)
	if elapsed > biz.HardTimeout+tolerance {
		v.over++
	}
	// 即使 CPU 争用延长了定时器，也必须遵守最终的墙钟限制。
	require.LessOrEqual(t, elapsed, biz.MaxWallTime+tolerance)
}

func (v *vectorTimes) log(t *testing.T) {
	t.Helper()
	t.Logf("%d 次请求中单次最长 %s，超过 110 ms 的有 %d 次", repeats, v.peak, v.over)
}

func testExecutionVectors(t *testing.T) {
	p, m := vectorPool(t, 1)
	for i, v := range []struct {
		name, code string
		native     bool
	}{
		{"loop", "while(true){}", false},
		{"async", "(async function(){await 1; while(true){}})()", false},
		{"doubling", "let s='x';while(true){s+=s;s.indexOf('!')}", false},
		{"array", "let a=[];while(true)a.push(new Array(1024).fill(1))", false},
		{"buffer", "let a=[];while(true){let v=new Uint8Array(1<<20);v.fill(1);a.push(v)}", false},
		{"forEach", "var a=[];a.length=4294967295;a.forEach(function(){})", true},
		{"regexp", "/^(a+)+$/.test('a'.repeat(4096)+'!')", true},
		{"indexOf", "Array.prototype.indexOf.call({length:3e8},1)", true},
		{"backref", `/^(a+)+\1$/.test('a'.repeat(128)+'!')`, true},
		{"stringify", "let x=[1];for(let i=0;i<24;i++)x=[x,x];JSON.stringify(x)", true},
		{"String", "let x=[1];for(let i=0;i<24;i++)x=[x,x];String(x)", true},
		{"repeat", "'x'.repeat(536870000)", true},
		{"arrayBuffer", "new ArrayBuffer(1073741824)", true},
		{"largeBufferLength", "return [new ArrayBuffer(1073741824).byteLength]", true},
		{"fill", "new Array(50000000).fill(0)", true},
		{"pad", "'x'.padStart(400000000,'ab')", true},
		{"split", "'x'.repeat(20000000).split('')", false},
	} {
		t.Run(v.name, func(t *testing.T) {
			key := biz.Key{Version: int64(i + 1)}
			src := biz.Source{Code: "function rawDataToProtocol(b){if(b.length){" + v.code + ";}return [1]}"}
			var times vectorTimes
			for range repeats {
				times.record(t, testResource(t, p, key, src, v.native))
			}
			times.log(t)
		})
	}
	require.Zero(t, m.count("crash"))
	t.Logf("执行子进程因时限更换 %d 次，因内存更换 %d 次", m.count("timeout"), m.count("memory"))
}

func testResource(t *testing.T, p *Pool, key biz.Key, src biz.Source, native bool) time.Duration {
	t.Helper()
	s := acquire(t, p)
	defer release(t, s)
	old := s.proc.pid
	require.NoError(t, s.Load(t.Context(), &key, src))
	mustWork := func() {
		r, err := s.Run(t.Context(), biz.Decode, biz.Input{}, nil)
		require.NoError(t, err)
		require.Equal(t, biz.OK, r.Status, "%+v", r)
		require.Equal(t, "[1]", string(r.Data))
	}
	mustWork()
	start := p.cfg.Clock.Now()
	r, err := s.Run(t.Context(), biz.Decode, biz.Input{Data: []byte{1}}, nil)
	elapsed := p.cfg.Clock.Since(start)
	require.NoError(t, err)
	require.Contains(t, []string{"memory", "timeout"}, r.Reason, "%+v", r)
	if r.Reason == "memory" {
		require.Equal(t, biz.Exception, r.Status)
	} else {
		require.Equal(t, biz.Timeout, r.Status)
	}
	replaced := s.pending != nil
	mustWork()
	if native || replaced {
		require.NotEqual(t, old, s.proc.pid)
	}
	return elapsed
}

func testCompileVectors(t *testing.T) {
	p, m := vectorPool(t, 1)
	for i, v := range []struct{ name, code string }{
		{"sum", "var x=" + strings.Repeat("1+", 8192) + "1"},
		{"pow", "function f(){return 7n**300000000n}"},
		{"regexp", "var expressions=[" + strings.Repeat(`/\W/i,`, 1000) + "]"},
		{"unicode", "var expressions=[" + strings.Repeat(`/(?:a|bc|\W){999}/i,`, 30) + "]"},
		{"groups", "var expression=/" + strings.Repeat(`(\W|`, 10000) + "x" + strings.Repeat(")", 10000) + "/i"},
		{"parentheses", strings.Repeat("(", 130000)},
	} {
		t.Run(v.name, func(t *testing.T) {
			src := biz.Source{Code: v.code}
			require.LessOrEqual(t, len(src.Code), biz.MaxSource)
			var times vectorTimes
			for range repeats {
				s := acquire(t, p)
				start := p.cfg.Clock.Now()
				err := s.Load(t.Context(), &biz.Key{Version: int64(i + 1)}, src)
				elapsed := p.cfg.Clock.Since(start)
				release(t, s)
				times.record(t, elapsed)
				ce, ok := errors.AsType[*biz.CompileError](err)
				require.True(t, ok, "预期编译失败，得到 %v", err)
				if i == 5 {
					require.False(t, ce.Resource)
				} else {
					require.Contains(t, []string{"memory", "timeout"}, ce.Reason)
				}
			}
			times.log(t)
		})
	}
	require.Zero(t, m.count("crash"))
}

func testRecycleVectors(t *testing.T) {
	p, m := vectorPool(t, 1)
	const bCode = "function rawDataToProtocol(){let a=[];for(let i=0;i<100;i++)a.push(new ArrayBuffer(1048576));return [a.length]}"
	// 新子进程的 VmData 约 80 MiB，第二个样例的常量约 66 MiB，合计超过 128 MiB 的更换阈值。
	// 求值耗时与常量大小成正比，常量更大时，较慢的机器总是先触及 100 ms 编译时限。
	for i, src := range []string{
		"function rawDataToProtocol(){let a=[];while(a.length<80)a.push(new ArrayBuffer(1048576));while(true){}}",
		"function unused(){return 1n<<550000000n} function rawDataToProtocol(){return [1]}",
		"function unused(){return 1n<<300000000n} function rawDataToProtocol(){return [1]}",
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			// 大常量求值偶尔会先触及编译时限。此时也检查 B 的执行，但不计入成功加载后回收的 20 对样本。
			complete := 0
			for attempt := 0; complete < repeats && attempt < 4*repeats; attempt++ {
				before := m.count("recycle")
				r := runTenant(t, p, biz.Key{TenantID: uuid.UUID{1}, Version: int64(i + 1)}, src)
				require.NotEqual(t, biz.ReasonMemory, r.Reason)
				if r.Status == biz.CompileFailed {
					require.Equal(t, 1, i)
					require.Equal(t, biz.ReasonTimeout, r.Reason)
				} else {
					complete++
					if i < 2 {
						require.Greater(t, m.count("recycle"), before)
					}
				}
				r = runTenant(t, p, biz.Key{TenantID: uuid.UUID{2}, Version: 1}, bCode)
				require.NotEqual(t, biz.ReasonMemory, r.Reason)
				if r.Status == biz.OK {
					require.Equal(t, "[100]", string(r.Data))
				} else {
					require.Equal(t, biz.Timeout, r.Status)
				}
			}
			require.Equal(t, repeats, complete)
		})
	}
	require.Zero(t, m.count("crash"))
}

func runTenant(t *testing.T, p *Pool, k biz.Key, src string) biz.Result {
	t.Helper()
	s, err := p.Acquire(t.Context(), k, biz.Decode)
	require.NoError(t, err)
	lease, ok := s.(*session)
	require.True(t, ok)
	defer release(t, lease)
	if err := s.Load(t.Context(), &k, biz.Source{Code: src}); err != nil {
		ce, ok := errors.AsType[*biz.CompileError](err)
		require.True(t, ok)
		require.True(t, ce.Resource)
		return biz.Result{Status: biz.CompileFailed, Reason: ce.Reason}
	}
	r, err := s.Run(t.Context(), biz.Decode, biz.Input{}, nil)
	require.NoError(t, err)
	return r
}

// TestCPULoad 在受限容器中临时制造核争用。独立执行时不启动负载。
func TestCPULoad(t *testing.T) {
	if os.Getenv("IOT_VECTOR_CPU_LOAD") != "1" {
		return
	}
	ctx := t.Context()
	for ctx.Err() == nil {
	}
}

func testPressure(t *testing.T) {
	p, m := vectorPool(t, 4)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for range 6 {
		cmd := exec.CommandContext(ctx, p.cfg.Executable, "-test.run=^TestCPULoad$", "-test.timeout=90s")
		cmd.Env = []string{"IOT_VECTOR_CPU_LOAD=1", "GOMAXPROCS=1"}
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _ = cmd.Wait() })
	}
	var g errgroup.Group
	var peak atomic.Int64
	for range 4 {
		g.Go(func() error {
			s, err := p.Acquire(ctx, biz.Key{}, biz.Decode)
			if err != nil {
				return err
			}
			defer s.Release(func() {})
			if err := s.Load(ctx, nil, biz.Source{Code: "function rawDataToProtocol(b){return {seq:b[0],n:b.length}}"}); err != nil {
				return err
			}
			in := biz.Input{Data: make([]byte, 54)}
			var longest time.Duration
			for range 5000 {
				start := p.cfg.Clock.Now()
				r, err := s.Run(ctx, biz.Decode, in, nil)
				if err != nil {
					return err
				}
				if r.Status != biz.OK {
					return fmt.Errorf("典型脚本误判: %+v，%v", r, m.last(r.Reason))
				}
				longest = max(longest, p.cfg.Clock.Since(start))
			}
			for old := peak.Load(); int64(longest) > old && !peak.CompareAndSwap(old, int64(longest)); {
				old = peak.Load()
			}
			return nil
		})
	}
	require.NoError(t, g.Wait())
	t.Logf("争用下 2 万次典型解码的单次最长往返 %s", time.Duration(peak.Load()))
	s := acquire(t, p)
	defer release(t, s)
	const script = `function rawDataToProtocol(b){let n=0;for(let i=0;i<b[0]*10000;i++) n+=i;return [n]}`
	require.NoError(t, s.Load(ctx, nil, biz.Source{Code: script}))
	used := s.Used()
	r, err := s.Run(ctx, biz.Decode, biz.Input{Data: []byte{10}}, nil)
	require.NoError(t, err)
	require.Equal(t, biz.OK, r.Status)
	loops := min(255, max(1, int(400*time.Millisecond/(s.Used()-used))))
	replaced := 0
	for i := range 16 {
		before, pending := s.Used(), s.pending != nil
		r, err := s.Run(ctx, biz.Decode, biz.Input{Data: []byte{byte(loops)}}, nil)
		require.NoError(t, err)
		require.Contains(t, []biz.Status{biz.OK, biz.Timeout}, r.Status)
		// 被父进程终止的条目按实际耗时计，更换子进程与重新编译计入下一条，都不受单条限额约束。
		if pending || s.pending != nil {
			replaced++
			continue
		}
		require.LessOrEqual(t, s.Used()-before, biz.ExecutionTime, "第 %d 条", i)
	}
	require.Zero(t, m.count("crash"))
	t.Logf("争用下 16 条的有效耗时 %s，其中 %d 条涉及更换子进程", s.Used(), replaced)
}
