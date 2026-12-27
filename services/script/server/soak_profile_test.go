//go:build scriptload && !integration

package server

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// soakWorker 只统计当前服务直接启动的子进程。PID 在回收时改变，可与计数一起核对。
type soakWorker struct {
	PID  int    `json:"pid"`
	RSS  uint64 `json:"rss_kib"`
	Data uint64 `json:"vmdata_kib"`
}

type soakPoint struct {
	Index       int          `json:"index"`
	UTC         time.Time    `json:"utc"`
	ElapsedMS   int64        `json:"elapsed_ms"`
	ParentRSS   uint64       `json:"parent_rss_kib"`
	Children    int          `json:"children"`
	ChildRSS    uint64       `json:"children_rss_kib"`
	Workers     []soakWorker `json:"workers"`
	Container   uint64       `json:"container_kib"`
	Decoded     int          `json:"decode"`
	Encoded     int          `json:"encode"`
	OK          int          `json:"ok"`
	Failed      int          `json:"failed"`
	Timeout     int          `json:"timeout"`
	Busy        int          `json:"tenant_busy"`
	Unavailable int          `json:"unavailable"`
	Open        int          `json:"circuit_open"`
	StartFailed float64      `json:"worker_start_failures"`
	Crash       float64      `json:"worker_crashes"`
	Memory      float64      `json:"worker_memory_exits"`
	Killed      float64      `json:"worker_timeouts"`
	Recycled    float64      `json:"worker_recycles"`
}

func statusValue(t *testing.T, status, key string) uint64 {
	t.Helper()
	for line := range strings.Lines(status) {
		if raw, ok := strings.CutPrefix(line, key+":"); ok {
			n, err := strconv.ParseUint(strings.Fields(raw)[0], 10, 64)
			require.NoError(t, err)
			return n
		}
	}
	// 正在回收的僵尸进程不再有 VmRSS 和 VmData。
	return 0
}

func (p *soakPoint) readWorkers(t *testing.T) {
	t.Helper()
	files, err := os.ReadDir("/proc")
	require.NoError(t, err)
	for _, f := range files {
		id, err := strconv.Atoi(f.Name())
		if err != nil || id == os.Getpid() {
			continue
		}
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", id))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		require.NoError(t, err)
		status := string(b)
		if statusValue(t, status, "PPid") != uint64(os.Getpid()) {
			continue
		}
		w := soakWorker{PID: id, RSS: statusValue(t, status, "VmRSS"), Data: statusValue(t, status, "VmData")}
		p.Workers = append(p.Workers, w)
		p.Children++
		p.ChildRSS += w.RSS
	}
}

func (e *loadEnv) soakSample(t *testing.T, index int, start time.Time, c counts) soakPoint {
	t.Helper()
	s := e.sample(t)
	p := soakPoint{
		Index: index, UTC: e.clk.Now().UTC(), ElapsedMS: e.clk.Since(start).Milliseconds(),
		ParentRSS: rssKiB(t), Container: memoryBytes(t) >> 10,
		Decoded: c.rows - c.encoded, Encoded: c.encoded, OK: c.success, Failed: c.rows - c.success,
		Timeout: c.timeout, Busy: c.busy, Unavailable: c.unavailable, Open: c.open,
		StartFailed: s.startFailed, Crash: s.crash, Memory: s.memory, Killed: s.timeout, Recycled: s.recycle,
	}
	p.readWorkers(t)
	b, err := json.Marshal(p)
	require.NoError(t, err)
	t.Logf("SOAK_SAMPLE %s", b)
	return p
}

// soakTraffic 复用短测的交错解码与编码负载。只保留累计计数，不保存逐条耗时。
type soakTraffic struct {
	mu     sync.Mutex
	wg     sync.WaitGroup
	totals counts
}

func (s *soakTraffic) snapshot() counts {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totals
}

func (s *soakTraffic) start(ctx context.Context, e *loadEnv, start time.Time, cfg soakConfig, loops int64) {
	n := min(cfg.rate, 50)
	gap := time.Duration(cfg.batch) * time.Second / time.Duration(cfg.rate)
	for i := range n {
		d := demand{tenant: i + 1, batch: cfg.batch, loops: loops, every: time.Duration(n) * gap}
		first := start.Add(time.Duration(i) * gap)
		s.wg.Go(func() { e.run(ctx, d, first, start.Add(cfg.duration), &s.mu, &s.totals) })
	}
}

// TestReplicaSoakProfile 在静态程序内部运行。定时使用绝对采样点，避免把采样处理时间逐次加到总时长。
func TestReplicaSoakProfile(t *testing.T) {
	require.Equal(t, "1", os.Getenv("IOT_SCRIPT_LOAD"))
	cfg, err := parseSoak(os.Getenv)
	require.NoError(t, err)
	e := loadReplica(t, false)
	loops := e.calibrate(t)
	t.Logf("SOAK_CONFIG duration=%s interval=%s rate=%d batch=%d cores=%d loops=%d",
		cfg.duration, cfg.interval, cfg.rate, cfg.batch, cfg.cores, loops)
	ctx, cancel := context.WithCancel(t.Context())
	traffic := &soakTraffic{totals: counts{aggregateOnly: true}}
	defer func() { cancel(); traffic.wg.Wait() }()
	start := e.clk.Now()
	first := e.soakSample(t, 0, start, traffic.snapshot())
	traffic.start(ctx, e, start, cfg, loops)
	parent, children, container := first.ParentRSS, first.ChildRSS, first.Container
	last := first
	intervals := int(cfg.duration / cfg.interval)
	for i := 1; i <= intervals; i++ {
		due := start.Add(time.Duration(i) * cfg.interval)
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-e.clk.After(e.clk.Until(due)):
		}
		if i == intervals {
			traffic.wg.Wait()
		}
		last = e.soakSample(t, i, start, traffic.snapshot())
		parent = max(parent, last.ParentRSS)
		children = max(children, last.ChildRSS)
		container = max(container, last.Container)
	}
	c := traffic.snapshot()
	target := int(cfg.duration * time.Duration(cfg.rate) / time.Second)
	t.Logf("SOAK_SUMMARY samples=%d elapsed_ms=%d target=%d sent=%d ok=%d failed=%d peak_parent_rss_kib=%d peak_children_rss_kib=%d peak_container_kib=%d",
		intervals+1, last.ElapsedMS, target, c.rows, c.success, last.Failed, parent, children, container)
	require.NoError(t, c.unexpected)
	require.GreaterOrEqual(t, c.rows, target, "未达到目标发送量")
	require.Zero(t, last.Failed, "有未成功执行的请求")
	require.Positive(t, last.Decoded)
	require.Positive(t, last.Encoded)
	require.Equal(t, 4, first.Children)
	require.Equal(t, 4, last.Children)
	require.Zero(t, last.StartFailed+last.Crash+last.Memory+last.Killed)
	require.Empty(t, c.latencies)
	require.Empty(t, e.waits.regular)
}
