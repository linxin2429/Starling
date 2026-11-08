package log

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// 采样默认值（见 DefaultSampling）。
const (
	defaultSamplingTick       = time.Second
	defaultSamplingFirst      = 100
	defaultSamplingThereafter = 100
)

// samplerSlots 是采样计数表的槽数。计数表大小固定，内存有上界；
// 不同的 level+msg 哈希到同一槽时共享配额，只会让采样略偏严格，不影响正确性。
const samplerSlots = 4096

// SamplingConfig 是高频日志采样配置（LOG-61）。
//
// 以 Tick 为窗口，按「级别 + 消息文本」计数：窗口内前 First 条全部输出，之后每 Thereafter 条输出 1 条，
// Thereafter 为 0 时丢弃窗口内其余全部。ERROR 及以上级别永不采样。
// 因此日志消息应使用固定文本，把变化的内容放在属性中（这也是结构化日志的基本要求）。
type SamplingConfig struct {
	// Enabled 为 true 时开启采样。
	Enabled bool `koanf:"enabled"`
	// Tick 为计数窗口，必须大于 0，默认 1s。
	Tick time.Duration `koanf:"tick"`
	// First 为每个窗口内每条消息无条件输出的条数，必须 ≥ 1，默认 100。
	First int `koanf:"first"`
	// Thereafter 为超出 First 后的采样间隔（每 N 条输出 1 条），0 表示全部丢弃，默认 100。
	Thereafter int `koanf:"thereafter"`
}

// DefaultSampling 返回默认采样配置：开启，每秒每条消息先输出 100 条，之后每 100 条输出 1 条。
func DefaultSampling() SamplingConfig {
	return SamplingConfig{
		Enabled:    true,
		Tick:       defaultSamplingTick,
		First:      defaultSamplingFirst,
		Thereafter: defaultSamplingThereafter,
	}
}

// Validate 校验采样配置；未开启时不做检查。
func (c SamplingConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	var errs []error
	if c.Tick <= 0 {
		errs = append(errs, errors.New("log: sampling.tick 必须大于 0"))
	}
	if c.First < 1 {
		errs = append(errs, errors.New("log: sampling.first 必须 ≥ 1"))
	}
	if c.Thereafter < 0 {
		errs = append(errs, errors.New("log: sampling.thereafter 不能为负"))
	}
	return errors.Join(errs...)
}

// sampler 是在 WithAttrs / WithGroup 派生出的全部处理器之间共享的采样状态。
type sampler struct {
	tick       int64
	first      uint64
	thereafter uint64
	clock      clock.Clock
	onDrop     func(slog.Level)
	counters   [samplerSlots]samplerCounter
}

// samplerCounter 是一个槽的窗口计数，无锁实现。
//
// 窗口序号与计数打包在同一个 64 位原子值中：高 32 位为窗口序号（UnixNano / Tick 取低 32 位），
// 低 32 位为窗口内计数。窗口切换与计数在同一次 CAS 中完成，并发下不会互相覆盖计数，
// 因此每个窗口输出的条数精确等于配置值。窗口按 Tick 对齐到时间轴（而非以首条日志为起点）。
type samplerCounter struct {
	state atomic.Uint64
}

// samplerCountMask 是打包状态中计数部分的掩码。
const samplerCountMask = 1<<32 - 1

// incr 计数加一并返回当前窗口内的计数；进入新窗口时从 1 重新计数，计数在 2^32-1 处饱和。
func (c *samplerCounter) incr(now, tick int64) uint64 {
	window := uint64(now/tick) << 32 //nolint:gosec // 只取窗口序号的低 32 位参与比较
	for {
		old := c.state.Load()
		next := window | 1
		if old&^samplerCountMask == window {
			next = old
			if old&samplerCountMask < samplerCountMask {
				next = old + 1
			}
		}
		if c.state.CompareAndSwap(old, next) {
			return next & samplerCountMask
		}
	}
}

func newSampler(cfg SamplingConfig, clk clock.Clock, onDrop func(slog.Level)) *sampler {
	return &sampler{
		tick:       int64(cfg.Tick),
		first:      uint64(cfg.First),      //nolint:gosec // Validate 已保证 First ≥ 1
		thereafter: uint64(cfg.Thereafter), //nolint:gosec // Validate 已保证 Thereafter ≥ 0
		clock:      clk,
		onDrop:     onDrop,
	}
}

// allow 判断该条日志是否输出。
func (s *sampler) allow(level slog.Level, msg string) bool {
	if level >= slog.LevelError {
		return true
	}
	n := s.counters[slot(level, msg)].incr(s.clock.Now().UnixNano(), s.tick)
	if n <= s.first || (s.thereafter > 0 && (n-s.first)%s.thereafter == 0) {
		return true
	}
	if s.onDrop != nil {
		s.onDrop(level)
	}
	return false
}

// slot 以 FNV-1a 计算 level+msg 的槽位，不产生内存分配。
func slot(level slog.Level, msg string) int {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	h = (h ^ uint32(int32(level))) * prime32 //nolint:gosec // 只取位模式参与哈希
	for i := 0; i < len(msg); i++ {
		h = (h ^ uint32(msg[i])) * prime32
	}
	return int(h % samplerSlots)
}

// samplingHandler 在下层处理器之前执行采样。
type samplingHandler struct {
	next slog.Handler
	s    *sampler
}

func (h *samplingHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.next.Enabled(ctx, l)
}

func (h *samplingHandler) Handle(ctx context.Context, r slog.Record) error {
	if !h.s.allow(r.Level, r.Message) {
		return nil
	}
	return h.next.Handle(ctx, r)
}

func (h *samplingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &samplingHandler{next: h.next.WithAttrs(attrs), s: h.s}
}

func (h *samplingHandler) WithGroup(name string) slog.Handler {
	return &samplingHandler{next: h.next.WithGroup(name), s: h.s}
}
