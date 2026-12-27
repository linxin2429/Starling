package data

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// CircuitPolicy 是各依赖共用的恢复策略，MaxProbeInterval 为零表示以业务请求作半开探测。
type CircuitPolicy struct {
	Failures, CloseSuccesses                     int
	ProbeInterval, MaxProbeInterval, WatchPeriod time.Duration
}

// Circuit 汇总一个依赖的失败，负责把状态变化同步通知所有受影响的消费门。
// 带后台探测的熔断禁用业务半开，探测成功后才换用新一代计数器。
type Circuit struct {
	name       string
	policy     CircuitPolicy
	clock      clock.Clock
	logger     *slog.Logger
	metrics    *Metrics
	gates      []*biz.Gate
	breaker    atomic.Pointer[gobreaker.TwoStepCircuitBreaker[struct{}]]
	wake       chan time.Duration
	mu         sync.Mutex
	watchUntil time.Time
	interval   time.Duration
}

// NewCircuit 构造不启动协程的熔断器，使用后台探测的依赖在组件 Run 中调用 watch。
func NewCircuit(name string, policy CircuitPolicy, clk clock.Clock, logger *slog.Logger,
	metrics *Metrics, gates ...*biz.Gate,
) *Circuit {
	c := &Circuit{
		name: name, policy: policy, clock: clk, logger: logger, metrics: metrics,
		gates: gates, wake: make(chan time.Duration, 1),
	}
	c.reset()
	return c
}

func (c *Circuit) reset() {
	timeout := c.policy.ProbeInterval
	if c.policy.MaxProbeInterval > 0 {
		timeout = math.MaxInt64
	}
	c.breaker.Store(gobreaker.NewTwoStepCircuitBreaker[struct{}](gobreaker.Settings{
		Name: c.name, Timeout: timeout, MaxRequests: uint32(max(1, min(10, c.policy.CloseSuccesses))),
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return c.watching() || int64(counts.ConsecutiveFailures) >= int64(c.policy.Failures)
		},
		OnStateChange: func(_ string, _, to gobreaker.State) {
			switch to {
			case gobreaker.StateOpen:
				c.open()
			case gobreaker.StateClosed:
				c.change(false)
			case gobreaker.StateHalfOpen:
				// 只允许少量真实请求，累计成功前维持熔断指标。
			}
		},
	}))
}

func (c *Circuit) allow() (func(error), error) {
	b := c.breaker.Load()
	if b == nil {
		return nil, gobreaker.ErrOpenState
	}
	return b.Allow()
}

func (c *Circuit) watching() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.clock.Now().Before(c.watchUntil)
}

func (c *Circuit) change(opened bool) {
	for _, gate := range c.gates {
		gate.Set(c.name, opened)
	}
	c.metrics.circuit(c.name, opened)
	if opened {
		c.logger.Warn("处理依赖熔断打开", "dependency", c.name)
	} else {
		c.logger.Info("处理依赖熔断关闭", "dependency", c.name)
	}
}

func (c *Circuit) backoff(d time.Duration) time.Duration {
	return d + min(c.policy.MaxProbeInterval-d, d)
}

func (c *Circuit) open() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.change(true)
	if c.policy.MaxProbeInterval == 0 {
		return
	}
	c.breaker.Store(nil)
	if c.clock.Now().Before(c.watchUntil) {
		c.interval = c.backoff(c.interval)
	} else {
		c.interval = c.policy.ProbeInterval
	}
	c.wake <- c.interval
}

func (c *Circuit) restore(interval time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.interval = interval
	c.watchUntil = c.clock.Now().Add(c.policy.WatchPeriod)
	c.reset()
	c.change(false)
}

func (c *Circuit) watch(ctx context.Context, probe func(context.Context) bool) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case interval := <-c.wake:
			c.check(ctx, interval, probe)
		}
	}
}

// check 按退避间隔探测，首次成功后改用初始间隔确认，恢复耗时不随故障时长增长。退避间隔留给观察期内的重新打开。
func (c *Circuit) check(ctx context.Context, interval time.Duration, probe func(context.Context) bool) {
	successes, wait := 0, interval
	for ctx.Err() == nil {
		timer := c.clock.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		ok := probe(call)
		cancel()
		if !ok {
			successes = 0
			interval = c.backoff(interval)
			wait = interval
			continue
		}
		successes++
		if successes >= c.policy.CloseSuccesses {
			c.restore(interval)
			return
		}
		wait = c.policy.ProbeInterval
	}
}
