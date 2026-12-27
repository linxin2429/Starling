package data

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/mq"
)

// UsageReader 读取流当前用量与 leader，用于判断是否可以恢复消费。
type UsageReader interface {
	StreamUsage(ctx context.Context, stream string) (mq.StreamUsage, error)
}

// Streams 按分区统计停顿。任一真实 PubAck 都清除所在分区的停顿计时。
type Streams struct {
	reader         UsageReader
	circuit        *Circuit
	names          []string
	stall          time.Duration
	minFree        float64
	mu             sync.Mutex
	since, lastAck []time.Time
}

// NewStreams 绑定一组使用同一个暂停门策略的流，分区序号对应 names 的下标。
func NewStreams(reader UsageReader, circuit *Circuit, names []string, stall time.Duration, minFree float64) *Streams {
	return &Streams{
		reader: reader, circuit: circuit, names: names, stall: stall, minFree: minFree,
		since: make([]time.Time, len(names)), lastAck: make([]time.Time, len(names)),
	}
}

// Name 是探测组件名。
func (s *Streams) Name() string { return "processor-probe-" + s.circuit.name }

// Run 负责流停顿时限与半开探测，取消时等待两个循环退出。
func (s *Streams) Run(ctx context.Context) error {
	var g errgroup.Group
	g.Go(func() error { return s.circuit.watch(ctx, s.probe) })
	ticker := s.circuit.clock.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return g.Wait()
		case <-ticker.C():
			s.checkStalls()
		}
	}
}

func (s *Streams) probe(ctx context.Context) bool {
	var group errgroup.Group
	for _, name := range s.names {
		group.Go(func() error {
			usage, err := s.reader.StreamUsage(ctx, name)
			if err != nil {
				return err
			}
			if !usage.HasLeader || usage.MaxBytes > 0 && float64(usage.Bytes) > (1-s.minFree)*float64(usage.MaxBytes) {
				return context.DeadlineExceeded
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return false
	}
	s.mu.Lock()
	clear(s.since)
	s.mu.Unlock()
	return true
}

func (s *Streams) checkStalls() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, start := range s.since {
		if !start.IsZero() && s.circuit.clock.Since(start) >= s.stall {
			s.trip()
			return
		}
	}
}

func (s *Streams) trip() {
	done, err := s.circuit.allow()
	if err == nil {
		done(context.DeadlineExceeded)
	}
}

func (s *Streams) ack(partition int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.since[partition] = time.Time{}
	s.lastAck[partition] = s.circuit.clock.Now()
}

// failed 接收到单条流满时立即打开；普通停顿只在整批同一分区没有成功时报告。
// 等待阶段超时后到达的确认也会重置停顿，防止已恢复的分区被旧批次重新判为故障。
func (s *Streams) failed(partition int, first time.Time, full bool) {
	if full {
		s.trip()
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastAck[partition].After(first) {
		return
	}
	if s.since[partition].IsZero() || first.Before(s.since[partition]) {
		s.since[partition] = first
	}
	if s.circuit.watching() || s.circuit.clock.Since(s.since[partition]) >= s.stall {
		s.trip()
	}
}
