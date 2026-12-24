// Package uplink 在 JetStream 确认后完成上行提交，按连接保序，并在分区间隔离背压。
package uplink

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Budget 用两层信号量保证一个分区最多占用节点配额的四分之一。
// 先获取分区名额，不能让等待停顿分区的任务占用节点名额。
type Budget struct {
	node  chan struct{}
	parts []chan struct{}
}

// NewBudget 分别为上行、QoS0 和连接事件建立固定预算。
func NewBudget(limit, partitions int) *Budget {
	b := &Budget{node: make(chan struct{}, limit), parts: make([]chan struct{}, partitions)}
	for i := range b.parts {
		b.parts[i] = make(chan struct{}, max(1, limit/4))
	}
	return b
}

// Acquire 等待上行或连接事件的名额，允许节点关闭时中断。
func (b *Budget) Acquire(ctx context.Context, p int, done <-chan struct{}) bool {
	select {
	case b.parts[p] <- struct{}{}:
	case <-done:
		return false
	case <-ctx.Done():
		return false
	}
	select {
	case b.node <- struct{}{}:
		return true
	case <-done:
	case <-ctx.Done():
	}
	<-b.parts[p]
	return false
}

// Try 对无需阻塞读循环的 QoS0 上行立即给出结果。
func (b *Budget) Try(p int) bool {
	select {
	case b.parts[p] <- struct{}{}:
	default:
		return false
	}
	select {
	case b.node <- struct{}{}:
		return true
	default:
		<-b.parts[p]
		return false
	}
}

// Release 在最终结果确定后归还名额。
func (b *Budget) Release(p int) { <-b.node; <-b.parts[p] }

// Partitions 按独立条件维护每个分区的停顿和连接事件积压。
type Partitions struct {
	clock      clock.Clock
	stallAfter time.Duration
	high, low  int
	states     []state
	metrics    *telemetry.Metrics
}

type state struct {
	mu                sync.Mutex
	failedAt          time.Time
	inflight, pending int
	blocked, probing  bool
	stalled           prometheus.Gauge
}

// NewPartitions 建立与发布者哈希一致的分区状态。
func NewPartitions(count int, cfg conf.ConnEvents, stallAfter time.Duration, clk clock.Clock,
	metrics *telemetry.Metrics,
) *Partitions {
	p := &Partitions{
		states: make([]state, count), clock: clk, stallAfter: stallAfter, high: cfg.PendingHigh,
		low: cfg.PendingLow, metrics: metrics,
	}
	for i := range count {
		p.states[i].stalled = metrics.Stalled.WithLabelValues(strconv.Itoa(i))
	}
	return p
}

// Reserve 在没有探测流量的停顿分区只授予一台新设备探测资格。
// 返回的回调须在线事件排队后或建连失败时调用。
func (p *Partitions) Reserve(partition int) (func(), bool) {
	s := &p.states[partition]
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.blocked {
		return nil, false
	}
	if !p.stalled(s) {
		return func() {}, true
	}
	if s.probing || s.inflight > 0 || s.pending > 0 {
		return nil, false
	}
	s.probing = true
	return func() { s.mu.Lock(); s.probing = false; s.mu.Unlock() }, true
}

// Pending 排队和确认时按分区更新积压，采用高低水位避免振荡。
func (p *Partitions) Pending(partition, delta int) {
	s := &p.states[partition]
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending += delta
	if s.pending > p.high {
		s.blocked = true
	} else if s.pending < p.low {
		s.blocked = false
	}
	p.metrics.Pending.Add(float64(delta))
}

// Observe 根据一次异步尝试的结果更新停顿状态，本地校验错误和名额不足除外。
func (p *Partitions) Observe(partition int, err error) {
	if errors.Is(err, biz.ErrPending) || errors.Is(err, biz.ErrInvalidEnvelope) {
		return
	}
	s := &p.states[partition]
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		s.failedAt = time.Time{}
	} else if s.failedAt.IsZero() {
		s.failedAt = p.clock.Now()
	}
	p.stalled(s)
}

func (p *Partitions) stalled(s *state) bool {
	if !s.failedAt.IsZero() && p.clock.Since(s.failedAt) >= p.stallAfter {
		s.stalled.Set(1)
		return true
	}
	s.stalled.Set(0)
	return false
}

// Tick 即使最后一次失败后分区没有后续流量，指标也能按时反映停顿。
func (p *Partitions) Tick() {
	for i := range p.states {
		s := &p.states[i]
		s.mu.Lock()
		p.stalled(s)
		s.mu.Unlock()
	}
}

func (p *Partitions) begin(partition, delta int) bool {
	s := &p.states[partition]
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight += delta
	p.metrics.Inflight.Add(float64(delta))
	return p.stalled(s)
}
