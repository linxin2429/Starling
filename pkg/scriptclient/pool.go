package scriptclient

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/linxin2429/Starling/pkg/clock"
)

// poolCircuit 的业务通道只在熔断关闭时开放，下一轮打开由 gobreaker 统计真实的平台侧失败。
// 半开阶段只有后台健康检查可以探测，避免恢复过程反复消耗转存消息的投递次数。
type poolCircuit struct {
	name   string
	cfg    PoolBreaker
	clock  clock.Clock
	hook   func(string, bool)
	logger *slog.Logger
	gauge  prometheus.Gauge
	gate   atomic.Pointer[gobreaker.TwoStepCircuitBreaker[struct{}]]
	wake   chan time.Duration

	// mu 串行化两种状态转换及其回调。业务调用及探测网络往返都不持有它。
	mu       sync.Mutex
	interval time.Duration
}

func newPoolCircuit(name string, cfg PoolBreaker, o options, logger *slog.Logger, m *signals) *poolCircuit {
	b := &poolCircuit{
		name: name, cfg: cfg, clock: o.clock, hook: o.hook, logger: logger,
		wake: make(chan time.Duration, 1), gauge: m.initPool(name),
	}
	b.reset(time.Time{})
	return b
}

func (b *poolCircuit) available() bool { return b.gate.Load() != nil }

func (b *poolCircuit) allow() (func(error), error) {
	gate := b.gate.Load()
	if gate == nil {
		return nil, ErrPoolUnavailable
	}
	// 如果取到 gate 后它才被打开，Allow 也会拒绝该请求。
	done, err := gate.Allow()
	if err != nil {
		return nil, ErrPoolUnavailable
	}
	return done, nil
}

func (b *poolCircuit) reset(watchUntil time.Time) {
	b.gate.Store(gobreaker.NewTwoStepCircuitBreaker[struct{}](gobreaker.Settings{
		Name: b.name,
		// 禁止通过业务请求进行半开探测。健康检查成功后换用新一代熔断器，
		// 旧代仍在途的调用不能改变新代计数。
		Timeout: math.MaxInt64,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return b.clock.Now().Before(watchUntil) || int64(counts.ConsecutiveFailures) >= int64(b.cfg.Failures)
		},
		OnStateChange: func(_ string, _, to gobreaker.State) {
			if to == gobreaker.StateOpen {
				b.open(watchUntil)
			}
		},
		IsExcluded: func(err error) bool { return errors.Is(err, errUncounted) },
	}))
}

func (b *poolCircuit) open(watchUntil time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gate.Store(nil)
	b.gauge.Set(1)
	if b.clock.Now().Before(watchUntil) {
		b.interval = b.backoff(b.interval)
	} else {
		b.interval = b.cfg.ProbeInterval
	}
	b.logger.Warn("脚本池熔断打开", "pool", b.name, "probe_interval", b.interval)
	if b.hook != nil {
		b.hook(b.name, false)
	}
	b.wake <- b.interval
}

func (b *poolCircuit) recover(interval time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.interval = interval
	b.gauge.Set(0)
	b.reset(b.clock.Now().Add(b.cfg.WatchPeriod))
	b.logger.Info("脚本池熔断关闭", "pool", b.name)
	if b.hook != nil {
		b.hook(b.name, true)
	}
}

func (b *poolCircuit) backoff(interval time.Duration) time.Duration {
	return interval + min(interval, b.cfg.MaxProbeInterval-interval)
}

// watch 每个池只有一个循环。调用方退出时同时取消等待中的定时器和在途健康检查。
func (b *poolCircuit) watch(ctx context.Context, health grpc_health_v1.HealthClient) {
	for {
		select {
		case <-ctx.Done():
			return
		case interval := <-b.wake:
			b.probe(ctx, health, interval)
		}
	}
}

// probe 按退避间隔探测，首次成功后改用初始间隔确认，恢复耗时不随故障时长增长。退避间隔留给观察期内的重新打开。
func (b *poolCircuit) probe(ctx context.Context, health grpc_health_v1.HealthClient, interval time.Duration) {
	successes, wait := 0, interval
	for {
		timer := b.clock.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
		check, cancel := context.WithTimeout(ctx, callTimeout)
		resp, err := health.Check(check, &grpc_health_v1.HealthCheckRequest{})
		cancel()
		if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			successes = 0
			interval = b.backoff(interval)
			wait = interval
			continue
		}
		successes++
		if successes == b.cfg.CloseSuccesses {
			b.recover(interval)
			return
		}
		wait = b.cfg.ProbeInterval
	}
}
