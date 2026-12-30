package ingest

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

const (
	verifySlots  = 8
	controlSlots = 8
	readSlots    = 80
	writeSlots   = maxConcurrent - readSlots - verifySlots - controlSlots
)

// IOObserver 记录一次技术请求的名额等待和往返，写请求的往返包含服务端确认。
// 未获名额时 elapsed 为零。items 为本次请求携带的记录数。
type IOObserver func(operation string, wait, elapsed time.Duration, items int)

// NewProcessorStore 为处理器打开带分区限额、批量提交及耗时观测的技术存储。
func NewProcessorStore(c *mq.Conn, clk clock.Clock, observe IOObserver, blocked func() bool) *Store {
	s := NewStore(c)
	s.clock, s.observe, s.atomicConn, s.blocked = clk, observe, s.js.Conn(), blocked
	return s
}

type permits chan struct{}

func (p permits) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case p <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p permits) release() { <-p }

// 先取得分区额度，避免热点分区在等待自身限额时占住全局名额。
type ioPermit struct {
	local, shared   permits
	store           *Store
	operation       string
	start, acquired time.Time
}

func (s *Store) request(ctx context.Context, stream, operation string) (ioPermit, error) {
	p := ioPermit{store: s, operation: operation, start: s.clock.Now()}
	switch operation {
	case "verify":
		p.shared = s.verifies
	case "guard":
		p.shared = s.control
	default:
		part := s.partition(stream)
		if part == nil {
			return ioPermit{}, ErrInvalid
		}
		if operation == "write" {
			p.shared, p.local = s.writes, part.writes
		} else {
			p.shared, p.local = s.reads, part.reads
		}
		if err := p.local.acquire(ctx); err != nil {
			p.report(0, 0)
			return ioPermit{}, err
		}
	}
	if err := p.shared.acquire(ctx); err != nil {
		if p.local != nil {
			p.local.release()
		}
		p.report(0, 0)
		return ioPermit{}, err
	}
	p.acquired = s.clock.Now()
	return p, nil
}

func (p ioPermit) release(items int) {
	elapsed := p.store.clock.Since(p.acquired)
	p.shared.release()
	if p.local != nil {
		p.local.release()
	}
	p.report(elapsed, items)
}

func (p ioPermit) report(elapsed time.Duration, items int) {
	if observe := p.store.observe; observe != nil {
		if p.acquired.IsZero() {
			p.acquired = p.store.clock.Now()
		}
		observe(p.operation, p.acquired.Sub(p.start), elapsed, items)
	}
}

type planPartition struct {
	reads, writes permits
	progress      progress
	queue         headQueue
}
