//go:build scriptload && !integration

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/script/conf"
	"github.com/linxin2429/Starling/services/script/internal/data/process"
)

// TestMain 运行静态容量测试程序。子进程和发布版共用命令入口、资源限制与帧协议。
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "worker" {
		cmd := WorkerCommand()
		cmd.SetArgs(os.Args[2:])
		if err := cmd.Execute(); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type profileProduct struct {
	productv1.UnimplementedInternalServiceServer
	calls atomic.Int64
}

// 版本号作为循环次数，只供本机校准用例。与 simulator 的 busy 帧使用相同的循环体。
func (p *profileProduct) ResolveProductScript(_ context.Context, r *productv1.ResolveProductScriptRequest) (*productv1.ProductScript, error) {
	p.calls.Add(1)
	src := profileSource(r.GetVersion())
	hash := sha256.Sum256([]byte(src))
	return &productv1.ProductScript{Source: src, SourceSha256: hex.EncodeToString(hash[:]), Version: r.GetVersion()}, nil
}

const (
	faultBase   int64 = 1 << 32
	wallVersion       = faultBase - 1
)

func profileSource(loops int64) string {
	if loops == wallVersion {
		// 补测持续占用槽位的情况，独立于循环次数校准受睿频、CPU 争用影响的场景。
		return `
			function work() { const until=Date.now()+45; while(Date.now()<until){} return [1]; }
			function rawDataToProtocol(bytes) { return work(); }
			function protocolToRawData(json) { return work(); }
		`
	}
	if loops >= faultBase {
		code := [...]string{
			"for (;;) {}",
			"new Array(4294967295).forEach(function(){})",
			"/^(a+)+(?=b)$/.test('a'.repeat(64)+'!')",
			"return [new ArrayBuffer(1073741824).byteLength]",
		}
		return "function rawDataToProtocol(){ " + code[(loops-faultBase)%4] + "; return [1] }"
	}
	return fmt.Sprintf(`
		function work() { var sum=0; for(var i=0;i<%d;i++) sum=(sum+i)|0; return sum; }
		function rawDataToProtocol(bytes) {return {x:work(),len:bytes.length};}
		function protocolToRawData(json) {return new Uint8Array([work()&255,json.a]);}
	`, loops)
}

type loadEnv struct {
	h      *Handle
	source *profileProduct
	client scriptv1.InternalServiceClient
	draft  scriptv1.InternalServiceClient
	clk    clock.Clock
	waits  *queueTimes
}

func loadReplica(t *testing.T, keepDurations bool) *loadEnv {
	t.Helper()
	cfg, keys := settings(t)
	cfg.Exec.Slots, cfg.Tenant.MaxConcurrency = 4, 2
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	product := grpc.NewServer()
	source := &profileProduct{}
	productv1.RegisterInternalServiceServer(product, source)
	done := make(chan error, 1)
	go func() { done <- product.Serve(ln) }()
	t.Cleanup(func() { product.Stop(); require.NoError(t, <-done) })
	cfg.Product.Target = "passthrough:///" + ln.Addr().String()
	h, err := New(t.Context(), &cfg, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- h.Run(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-stopped) })
	waits := &queueTimes{keepDurations: keepDurations}
	prev := otel.GetTracerProvider()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(waits))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		require.NoError(t, tp.Shutdown(context.WithoutCancel(t.Context())))
	})
	return &loadEnv{
		h: h, clk: h.app.Clock(), waits: waits, source: source,
		client: profileClient(t, h, &cfg, keys["processor"], "processor"),
		draft:  profileClient(t, h, &cfg, keys["product"], "product"),
	}
}

func profileClient(t *testing.T, h *Handle, cfg *conf.Config, key authn.SigningKey, caller string) scriptv1.InternalServiceClient {
	t.Helper()
	set, err := authn.NewKeySet(&key)
	require.NoError(t, err)
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, set, h.app.Clock(), idgen.V7{})
	require.NoError(t, err)
	tokens, err := authn.NewServiceTokenSource(issuer, caller, authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	cc, err := grpcx.Dial(grpcx.ClientConfig{Target: "passthrough:///" + h.GRPCAddr(), Timeout: 2 * time.Second, MaxAttempts: 1}, tokens)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	return scriptv1.NewInternalServiceClient(cc)
}

// 测试进程只保留排队时长与在途峰值，按阶段开始时设定的慢脚本版本区分两组。
type queueTimes struct {
	mu            sync.Mutex
	keepDurations bool
	slowVersion   int64
	regular, slow []time.Duration
	active, peak  int
}

func (q *queueTimes) OnStart(_ context.Context, span sdktrace.ReadWriteSpan) {
	if span.Name() == "script.Execute" {
		q.mu.Lock()
		q.active++
		q.peak = max(q.peak, q.active)
		q.mu.Unlock()
	}
}

func (*queueTimes) Shutdown(context.Context) error   { return nil }
func (*queueTimes) ForceFlush(context.Context) error { return nil }

func (q *queueTimes) OnEnd(span sdktrace.ReadOnlySpan) {
	if span.Name() != "script.Execute" {
		return
	}
	var version int64
	wait := time.Duration(-1)
	for _, attr := range span.Attributes() {
		switch attr.Key {
		case "script.queue_wait_ns":
			wait = time.Duration(attr.Value.AsInt64())
		case "script.version":
			version = attr.Value.AsInt64()
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.active--
	if !q.keepDurations || wait < 0 || version == 0 {
		return
	}
	if version == q.slowVersion || version >= faultBase {
		q.slow = append(q.slow, wait)
	} else {
		q.regular = append(q.regular, wait)
	}
}

func (q *queueTimes) reset(loads []demand) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.slow, q.regular, q.slowVersion = nil, nil, 0
	q.peak = q.active
	for _, d := range loads {
		if d.slow {
			q.slowVersion = d.loops
		}
	}
}

type demand struct {
	tenant, batch int
	loops         int64
	every, offset time.Duration
	slow          bool
}

func (d demand) request(encode bool) (*scriptv1.ScriptRef, []*scriptv1.ScriptInput) {
	ref := &scriptv1.ScriptRef{TenantId: fmt.Sprintf("0190f1ce-1234-7000-8000-%012d", d.tenant), ProductId: productA, Version: d.loops}
	in := make([]*scriptv1.ScriptInput, d.batch)
	for i := range in {
		data := make([]byte, 54)
		if encode {
			data = []byte(`{"a":1}`)
		}
		in[i] = &scriptv1.ScriptInput{Id: strconv.Itoa(i), Data: data}
	}
	return ref, in
}

type counts struct {
	rows, success, timeout, failed, busy, unavailable, open int
	encoded                                                 int
	aggregateOnly                                           bool
	unexpected                                              error
	latencies                                               []time.Duration
}

func (c *counts) record(n int, out []*scriptv1.ScriptOutput, err error, d time.Duration) {
	c.rows += n
	if !c.aggregateOnly {
		c.latencies = append(c.latencies, d)
	}
	if err != nil {
		switch errorx.ReasonOf(err) {
		case "SCRIPT_CIRCUIT_OPEN":
			c.open += n
		case "SCRIPT_TENANT_BUSY":
			c.busy += n
		case "UNAVAILABLE":
			c.unavailable += n
		default:
			c.unexpected = err
			c.failed += n
		}
		return
	}
	if len(out) != n {
		c.unexpected = fmt.Errorf("脚本输出 %d 条，输入 %d 条", len(out), n)
		c.failed += n
		return
	}
	for _, r := range out {
		switch r.Status {
		case scriptv1.ScriptOutput_STATUS_OK:
			c.success++
		case scriptv1.ScriptOutput_STATUS_TIMEOUT:
			c.timeout++
		default:
			c.failed++
		}
	}
}

func (c *counts) log(t *testing.T, phase, group string, elapsed time.Duration, waits []time.Duration) {
	t.Helper()
	if c.rows == 0 {
		return
	}
	require.NoError(t, c.unexpected)
	require.NotEmpty(t, waits)
	require.Equal(t, c.rows, c.success+c.timeout+c.failed+c.busy+c.unavailable+c.open, "响应必须覆盖全部输入")
	p99 := func(ds []time.Duration) time.Duration {
		slices.Sort(ds)
		return ds[(len(ds)*99-1)/100]
	}
	t.Logf("%s/%s %.1f 条/s 成功=%d/%d timeout=%d 其他失败=%d 过载=%d unavailable=%d 熔断=%d 批耗时P99=%s 等待P99=%s",
		phase, group, float64(c.success)/elapsed.Seconds(), c.success, c.rows,
		c.timeout, c.failed, c.busy, c.unavailable, c.open, p99(c.latencies), p99(waits))
}

func (e *loadEnv) run(ctx context.Context, d demand, first, end time.Time, mu *sync.Mutex, result *counts) {
	ref, raw := d.request(false)
	_, json := d.request(true)
	for i := 0; e.clk.Now().Before(end); i++ {
		if d.every > 0 {
			due := first.Add(time.Duration(i) * d.every)
			if !due.Before(end) {
				return
			}
			select {
			case <-e.clk.After(e.clk.Until(due)):
			case <-ctx.Done():
				return
			}
		}
		var out []*scriptv1.ScriptOutput
		var err error
		start := e.clk.Now()
		encode := i%2 == 1 && d.loops < faultBase
		if !encode {
			var r *scriptv1.DecodeRawResponse
			r, err = e.client.DecodeRaw(ctx, &scriptv1.DecodeRawRequest{Script: ref, Inputs: raw})
			out = r.GetOutputs()
		} else {
			var r *scriptv1.EncodeRawResponse
			r, err = e.client.EncodeRaw(ctx, &scriptv1.EncodeRawRequest{Script: ref, Inputs: json})
			out = r.GetOutputs()
		}
		latency := e.clk.Since(start)
		mu.Lock()
		if encode {
			result.encoded += d.batch
		}
		result.record(d.batch, out, err, latency)
		mu.Unlock()
		if errorx.ReasonOf(err) == "SCRIPT_CIRCUIT_OPEN" {
			if d.loops >= faultBase {
				// 失控注入阶段更换同一租户的脚本版本，保持对子进程的压力。
				ref.Version += 4
			} else if !result.aggregateOnly {
				// 本阶段短于熔断恢复时间，不继续对已熔断的脚本空转。
				return
			}
		}
	}
}

type processSample struct {
	occupancy, startFailed          float64
	memory, crash, timeout, recycle float64
}

func (e *loadEnv) sample(t *testing.T) processSample {
	t.Helper()
	list, err := e.h.app.Metrics().Gather()
	require.NoError(t, err)
	var out processSample
	for _, f := range list {
		switch f.GetName() {
		case "iot_script_worker_busy":
			out.occupancy = f.GetMetric()[0].GetGauge().GetValue()
		case "iot_script_worker_start_failures_total":
			out.startFailed = f.GetMetric()[0].GetCounter().GetValue()
		case "iot_script_worker_exits_total":
			for _, m := range f.GetMetric() {
				n := m.GetCounter().GetValue()
				for _, label := range m.GetLabel() {
					if label.GetName() == "reason" {
						out.record(label.GetValue(), n)
					}
				}
			}
		}
	}
	return out
}

func (s *processSample) record(reason string, n float64) {
	switch reason {
	case "timeout":
		s.timeout = n
	case "memory":
		s.memory = n
	case "crash":
		s.crash = n
	case "recycle":
		s.recycle = n
	}
}

func (e *loadEnv) phase(t *testing.T, name string, length time.Duration, loads []demand) {
	t.Helper()
	e.waits.reset(loads)
	before := e.sample(t)
	start := e.clk.Now()
	var regular, slow counts
	var mu sync.Mutex
	var g sync.WaitGroup
	for _, d := range loads {
		out := &regular
		if d.slow {
			out = &slow
		}
		g.Go(func() { e.run(t.Context(), d, start.Add(d.offset), start.Add(length), &mu, out) })
	}
	// 与 100 ms 的发包周期错开，避免反复在同一个请求到达点采样。
	tick := e.clk.NewTicker(97 * time.Millisecond)
	defer tick.Stop()
	n, total := 0, 0.0
	var rss, current uint64
	for e.clk.Since(start) < length {
		<-tick.C()
		total += e.sample(t).occupancy
		n++
		rss = max(rss, rssKiB(t))
		current = max(current, memoryBytes(t))
	}
	g.Wait()
	elapsed := e.clk.Since(start)
	after := e.sample(t)
	e.waits.mu.Lock()
	defer e.waits.mu.Unlock()
	regular.log(t, name, "普通租户", elapsed, e.waits.regular)
	slow.log(t, name, "慢租户", elapsed, e.waits.slow)
	for _, d := range loads {
		if d.loops >= faultBase {
			require.Zero(t, slow.success, "超限向量不应返回成功")
			require.Zero(t, slow.unavailable, "单个失控租户不应造成平台过载")
			require.Zero(t, slow.busy)
			require.Equal(t, regular.rows, regular.success)
			require.Positive(t, slow.open)
		}
	}
	require.Equal(t, before.crash, after.crash, "执行子进程不能因未知错误退出")
	t.Logf("%s 平均占用=%.2f 在途峰值=%d 父进程RSS峰值=%d KiB 容器用量峰值=%d KiB 子进程VmData=%v KiB 超时终止=%.0f 内存超限=%.0f 主动回收=%.0f",
		name, total/float64(n), e.waits.peak, rss, current>>10, workers(t),
		after.timeout-before.timeout, after.memory-before.memory, after.recycle-before.recycle)
}

func rssKiB(t *testing.T) uint64 {
	t.Helper()
	b, err := os.ReadFile("/proc/self/status")
	require.NoError(t, err)
	for l := range strings.Lines(string(b)) {
		if strings.HasPrefix(l, "VmRSS:") {
			n, err := strconv.ParseUint(strings.Fields(l)[1], 10, 64)
			require.NoError(t, err)
			return n
		}
	}
	t.Fatal("缺少 VmRSS")
	return 0
}

func memoryBytes(t *testing.T) uint64 {
	t.Helper()
	b, err := os.ReadFile("/sys/fs/cgroup/memory.current")
	if err != nil {
		b, err = os.ReadFile("/sys/fs/cgroup/memory/memory.usage_in_bytes")
	}
	require.NoError(t, err)
	v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	require.NoError(t, err)
	return v
}

func workers(t *testing.T) []uint64 {
	t.Helper()
	files, err := os.ReadDir("/proc")
	require.NoError(t, err)
	var memory []uint64
	for _, f := range files {
		id, err := strconv.Atoi(f.Name())
		if err != nil || id == os.Getpid() {
			continue
		}
		n, err := process.DataSize(id)
		if err == nil {
			memory = append(memory, n>>10)
		}
	}
	return memory
}

func (e *loadEnv) calibrate(t *testing.T) int64 {
	t.Helper()
	const loops = 50000
	// 四个租户并发校准四个执行槽位，避免仅采样单核睿频或单个子进程。
	var samples [20]time.Duration
	var g errgroup.Group
	for slot := range 4 {
		g.Go(func() error {
			req := &scriptv1.RunDraftScriptRequest{
				TenantId: fmt.Sprintf("0190f1ce-1234-7000-8000-%012d", slot+1), ProductId: productA, Source: profileSource(loops),
				ScriptFunction: scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL,
				Input:          &scriptv1.ScriptInput{Id: "1", Data: make([]byte, 54)},
			}
			for i := range 5 {
				res, err := e.draft.RunDraftScript(t.Context(), req)
				if err != nil {
					return fmt.Errorf("校准失败: %w", err)
				}
				if res.GetOutput().GetStatus() != scriptv1.ScriptOutput_STATUS_OK || res.GetDuration().AsDuration() <= 0 {
					return fmt.Errorf("校准脚本状态=%s 时长=%v", res.GetOutput().GetStatus(), res.GetDuration())
				}
				samples[slot*5+i] = res.GetDuration().AsDuration()
			}
			return nil
		})
	}
	require.NoError(t, g.Wait())
	slices.Sort(samples[:])
	median := (samples[9] + samples[10]) / 2
	t.Logf("校准 %d 次循环的脚本中位耗时 %s", loops, median)
	return int64(loops * time.Millisecond / median)
}

func (e *loadEnv) cacheProfile(t *testing.T, rate int64) {
	t.Helper()
	const products = 1000
	for _, phase := range []struct {
		name  string
		calls int64
	}{{"冷缓存", products}, {"热缓存", 0}} {
		e.waits.reset(nil)
		before := e.source.calls.Load()
		start := e.clk.Now()
		var g errgroup.Group
		for i := range 32 {
			g.Go(func() error {
				d := demand{tenant: 300 + i, batch: 1, loops: rate}
				for j := i; j < products; j += 32 {
					ref, in := d.request(false)
					ref.ProductId = fmt.Sprintf("0190f1ce-1234-7000-8000-%012d", 1000+j)
					r, err := e.client.DecodeRaw(t.Context(), &scriptv1.DecodeRawRequest{Script: ref, Inputs: in})
					if err != nil {
						return fmt.Errorf("产品 %d 解码失败: %w", j, err)
					}
					if len(r.GetOutputs()) != 1 || r.GetOutputs()[0].GetStatus() != scriptv1.ScriptOutput_STATUS_OK {
						return fmt.Errorf("产品 %d 没有得到成功结果", j)
					}
				}
				return nil
			})
		}
		require.NoError(t, g.Wait())
		calls := e.source.calls.Load() - before
		e.waits.mu.Lock()
		t.Logf("%s 产品数=%d 耗时=%s 回源次数=%d 在途峰值=%d", phase.name, products, e.clk.Since(start), calls, e.waits.peak)
		e.waits.mu.Unlock()
		require.Equal(t, phase.calls, calls)
	}
}

func mixedDemand(tenants int, slow, rate int64) []demand {
	var loads []demand
	for tenant := range tenants {
		d := demand{tenant: 20 + tenant + tenants*10, batch: 16, loops: slow, slow: true}
		loads = append(loads, d, d, d, d)
	}
	for other := range 50 {
		loads = append(loads, demand{
			tenant: 100 + other, batch: 16, loops: rate, every: 2500 * time.Millisecond,
			offset: time.Duration(other) * 50 * time.Millisecond,
		})
	}
	return loads
}

func TestReplicaProfile(t *testing.T) {
	require.Equal(t, "1", os.Getenv("IOT_SCRIPT_LOAD"))
	e := loadReplica(t, true)
	rate := e.calibrate(t)
	var baseline, saturation []demand
	for n := range 8 {
		saturation = append(saturation, demand{tenant: n + 1, batch: 16, loops: rate})
	}
	for n := range 50 {
		baseline = append(baseline, demand{tenant: n + 1, batch: 1, loops: rate, every: 100 * time.Millisecond, offset: time.Duration(n) * 2 * time.Millisecond})
	}
	e.phase(t, "500/s", 6*time.Second, baseline)
	e.phase(t, "满载", 4*time.Second, saturation)
	for _, ms := range []int64{1, 10, 40} {
		d := demand{tenant: 10, batch: 16, loops: rate * ms}
		e.phase(t, fmt.Sprintf("单租户%dms", ms), 4*time.Second, []demand{d, d})
	}
	for _, n := range []int{2, 3} {
		e.phase(t, fmt.Sprintf("%d慢租户", n), 10*time.Second, mixedDemand(n, 45*rate, rate))
		e.phase(t, fmt.Sprintf("%d慢租户墙钟", n), 10*time.Second, mixedDemand(n, wallVersion, rate))
	}
	healthy := demand{tenant: 201, batch: 1, loops: rate, every: 10 * time.Millisecond}
	e.phase(t, "隔离基线", 3*time.Second, []demand{healthy})
	for i, name := range []string{"死循环", "原生函数", "回溯正则", "内存上限"} {
		fault := demand{tenant: 202, batch: 1, loops: faultBase + int64(i), slow: true}
		e.phase(t, name, 3*time.Second, []demand{healthy, fault})
	}
	e.cacheProfile(t, rate)
}
