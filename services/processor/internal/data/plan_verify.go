package data

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const (
	// 主消费窗口已满时，新一批要等当前校验完成才能进入。
	verifyLimit   = min(512, biz.UplinkBatchSize*biz.UplinkConcurrency)
	verifyWait    = 10 * time.Millisecond
	verifyTimeout = 50 * time.Millisecond
)

type guardVerifier interface {
	Verify(context.Context, ingest.Guard, int, []ingest.Plan) error
}

type verifyBatch struct {
	guard      ingest.Guard
	plans      []ingest.Plan
	bytes      int
	full, done chan struct{}
	err        error
}

// partitionVerifier 每个分区允许一批校验在途。首个排队者负责整批，不单独启动后台协程。
type partitionVerifier struct {
	store   guardVerifier
	metrics *Metrics
	clock   clock.Clock
	slot    int
	token   chan struct{}
	mu      sync.Mutex
	current *verifyBatch
}

func (v *partitionVerifier) detach(b *verifyBatch) {
	if v.current == b {
		close(b.full)
		v.current = nil
	}
}

func (v *partitionVerifier) enqueue(g ingest.Guard, plan ingest.Plan) (*verifyBatch, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	b := v.current
	if b != nil && (b.guard != g || b.bytes+len(plan.Data) > planBatchBytes) {
		v.detach(b)
		b = nil
	}
	leader := b == nil
	if leader {
		b = &verifyBatch{guard: g, full: make(chan struct{}), done: make(chan struct{})}
		v.current = b
	}
	b.plans = append(b.plans, plan)
	b.bytes += len(plan.Data)
	if len(b.plans) == verifyLimit || b.bytes >= planBatchBytes {
		v.detach(b)
	}
	return b, leader
}

func (v *partitionVerifier) verify(ctx context.Context, g ingest.Guard, plan ingest.Plan) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, verifyTimeout)
	defer cancel()
	b, leader := v.enqueue(g, plan)
	if leader {
		start := v.clock.Now()
		v.flush(ctx, b)
		result := verifyResult(errors.Join(ctx.Err(), b.err))
		labels := v.metrics.verifyDuration.WithLabelValues(partitionLabel(g.Partition), result)
		labels.Observe(v.clock.Since(start).Seconds())
	}
	// 刷新者始终由本批首项的 50ms 截止约束。其余项在结果明确前不释放被引用的计划。
	<-b.done
	if err := ctx.Err(); err != nil {
		v.metrics.failIngest("verify_timeout")
		return err
	}
	return b.err
}

func (v *partitionVerifier) flush(ctx context.Context, b *verifyBatch) {
	defer close(b.done)
	defer func() {
		b.plans = nil
		if recover() != nil {
			b.err = biz.ErrHandlerPanic
		}
	}()
	timer := v.clock.NewTimer(verifyWait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C():
	case <-b.full:
	}
	v.mu.Lock()
	v.detach(b)
	v.mu.Unlock()
	select {
	case <-ctx.Done():
		b.err = ctx.Err()
		return
	case v.token <- struct{}{}:
	}
	b.err = v.submit(ctx, b)
	if b.err == nil {
		v.metrics.verifyItems.WithLabelValues(partitionLabel(b.guard.Partition)).Add(float64(len(b.plans)))
		return
	}
	v.metrics.failIngest("verify")
	// 同一边界的在途条件竞争有界退避，再由源重投重新读取整个边界与所有原文。
	// 旧序号冲突、确认丢失均不在原校验批次上重试。
	if api, ok := errors.AsType[*jetstream.APIError](b.err); ok && api.ErrorCode == 10164 {
		var noise [1]byte
		_, _ = rand.Read(noise[:])
		delay := time.Duration(1+noise[0]%8) * time.Millisecond
		select {
		case <-ctx.Done():
		case <-v.clock.After(delay):
		}
	}
}

func (v *partitionVerifier) submit(ctx context.Context, b *verifyBatch) error {
	defer func() { <-v.token }()
	if err := ctx.Err(); err != nil {
		return err
	}
	return v.store.Verify(ctx, b.guard, v.slot, b.plans)
}
