package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// BenchmarkConnectorDensity 测单个真实 TCP 接入进程，外部服务由内存替身提供。
// 只用于进程容量对照，全栈验收仍由 test/load 执行。
func BenchmarkConnectorDensity(b *testing.B) {
	if !slices.Contains(strings.Split(os.Getenv("IOT_TEST_SUITE"), ","), "load") {
		b.Skip("需显式选择 IOT_TEST_SUITE=load")
	}
	n, err := strconv.Atoi(os.Getenv("IOT_CONNECTOR_BENCH_DEVICES"))
	if err != nil || n < 1 || n > 200_000 {
		b.Fatal("需设置 IOT_CONNECTOR_BENCH_DEVICES 为 1 到 200000")
	}
	require.Equal(b, "1x", flag.Lookup("test.benchtime").Value.String(), "独立进程基准只接受 -benchtime=1x")
	for b.Loop() {
		if flag.NArg() == 1 {
			densityDevices(b, flag.Arg(0), n)
		} else {
			require.Zero(b, flag.NArg())
			densityMeasure(b, n)
		}
	}
}

func densityMeasure(b *testing.B, n int) {
	ctx, cancel := context.WithTimeout(b.Context(), 20*time.Minute)
	var guard sync.WaitGroup
	guard.Go(func() { watchDensityMemory(ctx, b, cancel) })
	defer func() {
		cancel()
		guard.Wait()
	}()

	backend := new(densityBackend)
	addr := backend.start(b, n)
	for range 4 {
		runtime.GC()
	}
	debug.FreeOSMemory()
	b.Logf("go=%s procs=%d gc=%s limit=%s devices=%d", runtime.Version(), runtime.GOMAXPROCS(0),
		os.Getenv("GOGC"), os.Getenv("GOMEMLIMIT"), n)

	// 子进程独立持有设备套接字，结果通过 fd 3 回传。收到父进程采样完成的通知才开始下一轮。
	reader, writer, err := os.Pipe()
	require.NoError(b, err)
	defer reader.Close()
	defer writer.Close()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^$", "-test.bench=^BenchmarkConnectorDensity$", "-test.benchtime=1x", "--", addr)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr, cmd.ExtraFiles = &output, os.Stderr, []*os.File{writer}
	next, err := cmd.StdinPipe()
	require.NoError(b, err)
	require.NoError(b, cmd.Start())
	finished := false
	defer func() {
		if !finished {
			cancel()
		}
		if err := cmd.Wait(); err != nil {
			b.Errorf("设备进程退出 %v，%s", err, output.String())
		}
	}()
	require.NoError(b, writer.Close())
	var online densityUsage
	prev := densityStats(b)
	for round := 0; round <= densityPing; round++ {
		var sample densitySample
		require.NoError(b, binary.Read(reader, binary.LittleEndian, &sample))
		// SUBACK 与异步上线事件可能乱序。首轮上报前等事件全部到齐，之后不再允许增减。
		if round == 0 && backend.connects.Load() < int64(n) {
			require.Eventually(b, func() bool { return backend.connects.Load() == int64(n) }, 5*time.Second, time.Millisecond)
		}
		now := densityStats(b)
		require.Equal(b, float64(n), testutil.ToFloat64(backend.active))
		require.Equal(b, int64(n), backend.connects.Load())
		require.Zero(b, backend.disconnects.Load())
		require.Equal(b, int64(n*min(round, densityRounds)), backend.published.Load())
		b.Logf("round=%d count=%d rate=%.1f/s p99=%v late99=%v full99=%v clientMiB=%d heapMiB=%d stackMiB=%d rssMiB=%d peakMiB=%d cpu_s=%.3f gcCPU_s=%.3f gc=%d",
			round, n, float64(n)/sample.Elapsed.Seconds(), sample.Reply99, sample.Late99, sample.Full99,
			sample.ClientMiB, now.mem.HeapAlloc>>20, now.mem.StackInuse>>20, now.rss, now.peak,
			now.cpu-prev.cpu, now.gcCPU-prev.gcCPU, now.mem.NumGC-prev.mem.NumGC)
		switch round {
		case 0:
			online = now
		case densityRounds:
			count := float64(n * densityRounds)
			rate := count / now.at.Sub(online.at).Seconds()
			b.Logf("confirmed=%.0f elapsed=%v rate=%.1f/s cpu_s=%.3f gcCPU_s=%.3f gc=%d bytes/msg=%.1f allocs/msg=%.2f",
				count, now.at.Sub(online.at), rate, now.cpu-online.cpu, now.gcCPU-online.gcCPU, now.mem.NumGC-online.mem.NumGC,
				float64(now.mem.TotalAlloc-online.mem.TotalAlloc)/count, float64(now.mem.Mallocs-online.mem.Mallocs)/count)
			b.ReportMetric(0, "ns/op")
			b.ReportMetric(rate, "confirmed/s")
			if n == 200_000 && rate < 20_000 {
				b.Errorf("每秒完成 %.1f 条，低于 20000 条", rate)
			}
		case densityPing:
			b.ReportMetric(float64(now.peak), "MiB-peak")
		}
		if round >= 1 && round <= densityRounds && sample.Reply99 >= 100*time.Millisecond {
			b.Errorf("第 %d 轮上报 P99 为 %v", round, sample.Reply99)
		}
		prev = now
		backend.round.Store(int32(round + 1))
		_, err = next.Write([]byte{1})
		require.NoError(b, err)
	}
	finished = true
}

type densityUsage struct {
	at         time.Time
	cpu, gcCPU float64
	rss, peak  int64
	mem        runtime.MemStats
}

func densityStats(b *testing.B) densityUsage {
	var usage syscall.Rusage
	require.NoError(b, syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	u := densityUsage{
		at: time.Now(), cpu: float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9,
	}
	runtime.ReadMemStats(&u.mem)
	samples := []metrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}}
	metrics.Read(samples)
	u.gcCPU = samples[0].Value.Float64()
	var err error
	u.rss, err = densityMiB("/proc/self/status", "VmRSS")
	require.NoError(b, err)
	u.peak, err = densityMiB("/proc/self/status", "VmHWM")
	require.NoError(b, err)
	return u
}

func densityMiB(path, key string) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if raw, ok := strings.CutPrefix(line, key+":"); ok {
			var kib int64
			_, err := fmt.Sscanf(raw, "%d kB", &kib)
			return kib >> 10, err
		}
	}
	return 0, fmt.Errorf("%s 中缺少 %s", path, key)
}

func watchDensityMemory(ctx context.Context, b *testing.B, cancel context.CancelFunc) {
	tick := time.Tick(2 * time.Second)
	for {
		free, err := densityMiB("/proc/meminfo", "MemAvailable")
		rss, rssErr := densityMiB("/proc/self/status", "VmRSS")
		if err != nil || rssErr != nil || free <= 1600 || rss >= 6700 {
			b.Errorf("内存保护停止运行，主机可用 %d MiB (%v)，服务端 RSS %d MiB (%v)", free, err, rss, rssErr)
			cancel()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick:
		}
	}
}
