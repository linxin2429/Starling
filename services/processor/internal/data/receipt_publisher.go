package data

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/nats-io/nats.go"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const receiptLimit = 64

// receiptPublisher 的名额只能在真正的 PubAck 回调或提交失败时释放。
// 业务调用超时会保留源消息，不假设服务端也取消了发布。
type receiptPublisher struct {
	blocked  func() bool
	send     func(context.Context, *nats.Msg, func(mq.PubAck, error)) error
	slots    chan struct{}
	draining atomic.Bool
	drained  chan struct{}
	once     sync.Once
}

func newReceiptPublisher(pub *mq.Publisher) *receiptPublisher {
	return &receiptPublisher{
		slots: make(chan struct{}, receiptPending), drained: make(chan struct{}),
		send: func(ctx context.Context, msg *nats.Msg, done func(mq.PubAck, error)) error {
			_, err := pub.PublishMsgAsync(ctx, msg, mq.WithOnDone(done))
			return err
		},
	}
}

func (p *receiptPublisher) release() {
	<-p.slots
	if p.draining.Load() && len(p.slots) == 0 {
		p.once.Do(func() { close(p.drained) })
	}
}

func (p *receiptPublisher) drain(ctx context.Context) error {
	p.draining.Store(true)
	if len(p.slots) == 0 {
		return nil
	}
	select {
	case <-p.drained:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("processor: 等待 %d 个处理凭证确认: %w", len(p.slots), ctx.Err())
	}
}

func (p *receiptPublisher) publish(ctx context.Context, msg *nats.Msg) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.slots <- struct{}{}:
	}
	if p.draining.Load() || p.blocked != nil && p.blocked() {
		p.release()
		return biz.ErrProcessing
	}
	release := sync.OnceFunc(p.release)
	submitted := false
	defer func() {
		if !submitted {
			release()
		}
	}()
	result := make(chan error, 1)
	err := p.send(ctx, msg, func(ack mq.PubAck, err error) {
		defer release()
		if err == nil {
			_, err = confirmedSequence(ack, mq.StreamIngestReceipts)
			// 每批只发送一次且有新 ID。首次发布却命中既有键时，不能证明内容一致。
			if ack.Duplicate {
				err = biz.ErrProcessing
			}
		}
		result <- err
	})
	if err != nil {
		return err
	}
	submitted = true
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type receiptSource struct {
	partition int
	pool      string
}

func (i *Ingest) source(c *biz.Completion) (receiptSource, bool) {
	pos := &c.Position
	if !i.validPosition(pos) || len(c.MaxEventSeq) > len(i.parts) ||
		c.MaxRetrySeq != 0 && c.MaxRetrySeq <= i.baseline.ScriptRetry.LastSeq {
		return receiptSource{}, false
	}
	for p, n := range c.MaxEventSeq {
		if n != 0 && n <= i.baseline.Events[p].LastSeq {
			return receiptSource{}, false
		}
	}
	if pos.Pool != "" {
		return receiptSource{pool: pos.Pool}, c.MaxRetrySeq == 0
	}
	return receiptSource{partition: pos.Partition}, true
}

// Confirm 不等下一批。按确实处理成功的物理序号发凭证，每条凭证独立确认或失败。
// 重投可重复置位，批次内同一物理序号只列一次，并保留全部已确认的下游上界。
func (i *Ingest) Confirm(ctx context.Context, items []biz.Completion) []error {
	errs := make([]error, len(items))
	if i.unavailable() {
		for n := range errs {
			errs[n] = biz.ErrProcessing
		}
		return errs
	}
	groups := make(map[receiptSource][]int)
	for index := range items {
		key, ok := i.source(&items[index])
		if !ok {
			errs[index] = biz.ErrEnvelopeInvalid
			continue
		}
		groups[key] = append(groups[key], index)
	}
	var group sync.WaitGroup
	for key, indices := range groups {
		slices.SortFunc(indices, func(a, b int) int {
			return cmp.Compare(items[a].Position.PhysicalSequence, items[b].Position.PhysicalSequence)
		})
		for chunk := range slices.Chunk(indices, receiptLimit) {
			group.Go(func() {
				err := i.confirmBatch(ctx, key, items, chunk)
				if err != nil {
					i.metrics.failIngest("receipt")
					i.backoff()
					for _, index := range chunk {
						errs[index] = errors.Join(biz.ErrProcessing, err)
					}
				}
			})
		}
	}
	group.Wait()
	return errs
}

func (i *Ingest) confirmBatch(ctx context.Context, key receiptSource,
	items []biz.Completion, indices []int,
) (err error) {
	defer func() {
		if recover() != nil {
			err = biz.ErrHandlerPanic
		}
	}()
	b := &eventv1.IngestReceiptBatch{
		Mid: idgen.NewString(), SourceEpoch: i.cfg.Epoch, MaxEventSeq: make([]int64, len(i.parts)),
		SourceSequences: make([]int64, 0, len(indices)),
	}
	if key.pool != "" {
		b.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY
		b.Source = &eventv1.IngestReceiptBatch_ScriptPool{ScriptPool: key.pool}
	} else {
		if key.partition < 0 || key.partition >= 1024 {
			return biz.ErrEnvelopeInvalid
		}
		b.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_UPLINK
		b.Source = &eventv1.IngestReceiptBatch_SourcePartition{SourcePartition: uint32(key.partition)}
	}
	var prev biz.InputPosition
	for _, index := range indices {
		c := &items[index]
		seq := c.Position.PhysicalSequence
		if seq != prev.PhysicalSequence {
			b.SourceSequences = append(b.SourceSequences, seq)
			prev = c.Position
		} else if prev != c.Position {
			return biz.ErrEnvelopeInvalid
		}
		b.MaxRetrySeq = max(b.MaxRetrySeq, c.MaxRetrySeq)
		for p, n := range c.MaxEventSeq {
			b.MaxEventSeq[p] = max(b.MaxEventSeq[p], n)
		}
	}
	msg, err := i.cfg.Build(messageContext(ctx, nil), i.builder, b)
	if err != nil {
		return err
	}
	if err := i.receipts.publish(ctx, msg); err != nil {
		return err
	}
	if i.unavailable() {
		return biz.ErrProcessing
	}
	i.metrics.observeReceipt(key, len(b.GetSourceSequences()), msg.Size())
	return nil
}
