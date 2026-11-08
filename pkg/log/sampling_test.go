package log_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/log"
)

// syncBuffer 是并发安全的输出缓冲。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) count(substr string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), substr)
}

// dropCounter 按级别统计被丢弃的条数。
type dropCounter struct {
	mu sync.Mutex
	n  map[slog.Level]int
}

func (d *dropCounter) hook(l slog.Level) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.n == nil {
		d.n = map[slog.Level]int{}
	}
	d.n[l]++
}

func (d *dropCounter) get(l slog.Level) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n[l]
}

type sampledLogger struct {
	l     *slog.Logger
	out   *syncBuffer
	drops *dropCounter
	clk   *clock.Fake
}

func newSampled(t *testing.T, sc log.SamplingConfig) sampledLogger {
	t.Helper()
	s := sampledLogger{out: &syncBuffer{}, drops: &dropCounter{}, clk: clock.NewFake(time.Unix(1_700_000_000, 0))}
	l, _, err := log.NewWithOptions(log.Config{Level: "debug", Sampling: sc}, s.out,
		log.WithAttrs(slog.String(log.KeyService, "svc")),
		log.WithClock(s.clk),
		log.WithDropHook(s.drops.hook),
	)
	require.NoError(t, err)
	s.l = l
	return s
}

func TestSamplingWithinWindow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		first      int
		thereafter int
		level      slog.Level
		n          int
		wantOut    int
	}{
		{name: "前 First 条全部输出，其余丢弃", first: 2, thereafter: 0, level: slog.LevelInfo, n: 5, wantOut: 2},
		{name: "之后每 Thereafter 条输出 1 条", first: 2, thereafter: 3, level: slog.LevelInfo, n: 10, wantOut: 4},
		{name: "未超过 First 不丢弃", first: 10, thereafter: 0, level: slog.LevelWarn, n: 10, wantOut: 10},
		{name: "DEBUG 同样采样", first: 1, thereafter: 2, level: slog.LevelDebug, n: 5, wantOut: 3},
		{name: "ERROR 不采样", first: 1, thereafter: 0, level: slog.LevelError, n: 20, wantOut: 20},
		{name: "高于 ERROR 不采样", first: 1, thereafter: 0, level: slog.LevelError + 4, n: 5, wantOut: 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := newSampled(t, log.SamplingConfig{Enabled: true, Tick: time.Second, First: tt.first, Thereafter: tt.thereafter})
			for range tt.n {
				s.l.Log(context.Background(), tt.level, "高频消息", "k", 1)
			}
			assert.Equal(t, tt.wantOut, s.out.count("高频消息"))
			assert.Equal(t, tt.n-tt.wantOut, s.drops.get(tt.level))
		})
	}
}

func TestSamplingKeysAndWindows(t *testing.T) {
	t.Parallel()
	s := newSampled(t, log.SamplingConfig{Enabled: true, Tick: time.Second, First: 1, Thereafter: 0})
	ctx := context.Background()

	// 不同消息、不同级别分别计数。
	s.l.Info("消息A")
	s.l.Info("消息A")
	s.l.Info("消息B")
	s.l.Warn("消息A")
	assert.Equal(t, 2, s.out.count("消息A"), "INFO 与 WARN 的消息A 各输出 1 条")
	assert.Equal(t, 1, s.out.count("消息B"))
	assert.Equal(t, 1, s.drops.get(slog.LevelInfo))

	// WithAttrs / WithGroup 派生的日志器共享计数。
	s.l.With("x", 1).WithGroup("g").InfoContext(ctx, "消息A")
	assert.Equal(t, 2, s.out.count("消息A"))
	assert.Equal(t, 2, s.drops.get(slog.LevelInfo))

	// 窗口未到期仍然丢弃；到期后重新计数。
	s.clk.Advance(999 * time.Millisecond)
	s.l.Info("消息A")
	assert.Equal(t, 2, s.out.count("消息A"))
	s.clk.Advance(time.Millisecond)
	s.l.Info("消息A")
	assert.Equal(t, 3, s.out.count("消息A"), "新窗口内的第一条应输出")
	assert.Equal(t, 4, s.out.count(`"service":"svc"`), "输出的每条日志都带固定字段")
}

func TestSamplingDisabledAndLevels(t *testing.T) {
	t.Parallel()
	out := &syncBuffer{}
	l, lv, err := log.NewWithOptions(log.Config{Level: "warn"}, out, log.WithClock(nil))
	require.NoError(t, err)
	for range 300 {
		l.Warn("未开启采样")
	}
	l.Info("低于级别")
	assert.Equal(t, 300, out.count("未开启采样"))
	assert.Equal(t, 0, out.count("低于级别"))

	// 开启采样时，级别过滤仍然生效且不计入采样。
	s := newSampled(t, log.SamplingConfig{Enabled: true, Tick: time.Second, First: 1})
	assert.True(t, s.l.Enabled(context.Background(), slog.LevelDebug))
	lv.Set(slog.LevelError)
	assert.False(t, l.Enabled(context.Background(), slog.LevelWarn))
}

func TestSamplingConcurrent(t *testing.T) {
	t.Parallel()
	const goroutines, perG = 8, 200
	s := newSampled(t, log.SamplingConfig{Enabled: true, Tick: time.Second, First: 10, Thereafter: 50})
	var wg sync.WaitGroup
	var calls atomic.Int64
	for range goroutines {
		wg.Go(func() {
			for range perG {
				s.l.Info("并发消息")
				calls.Add(1)
			}
		})
	}
	wg.Wait()
	out := s.out.count("并发消息")
	assert.Equal(t, int(calls.Load()), out+s.drops.get(slog.LevelInfo), "输出与丢弃之和等于调用次数")
	// 1600 次调用：前 10 条全部输出，其余第 60、110、…、1560 条各输出 1 条（共 31 条）；并发下计数不丢失。
	assert.Equal(t, 41, out, "并发下每个窗口输出条数精确等于配置值")
}

func TestSamplingConfigValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		cfg     log.SamplingConfig
		wantErr string
	}{
		{name: "未开启不校验", cfg: log.SamplingConfig{Tick: -1}},
		{name: "默认值合法", cfg: log.DefaultSampling()},
		{name: "tick 非正", cfg: log.SamplingConfig{Enabled: true, First: 1}, wantErr: "sampling.tick"},
		{name: "first 小于 1", cfg: log.SamplingConfig{Enabled: true, Tick: time.Second}, wantErr: "sampling.first"},
		{
			name: "thereafter 为负", cfg: log.SamplingConfig{Enabled: true, Tick: time.Second, First: 1, Thereafter: -1},
			wantErr: "sampling.thereafter",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			_, _, err = log.New(log.Config{Sampling: tt.cfg}, &bytes.Buffer{})
			require.ErrorContains(t, err, tt.wantErr, "New 应拒绝非法采样配置")
		})
	}
	d := log.DefaultSampling()
	assert.True(t, d.Enabled)
	assert.Equal(t, time.Second, d.Tick)
	assert.Equal(t, 100, d.First)
	assert.Equal(t, 100, d.Thereafter)
}
