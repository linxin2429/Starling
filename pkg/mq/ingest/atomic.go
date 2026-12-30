package ingest

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

const (
	headLimit = 64
	headBytes = 1 << 20
	headWait  = 3 * time.Millisecond
)

type atomicPublisher interface {
	PublishMsg(*nats.Msg) error
	RequestMsgWithContext(context.Context, *nats.Msg) (*nats.Msg, error)
}

type inlineHead struct {
	seq     int64
	subject string
	body    []byte
}

type headBatch struct {
	stop       <-chan struct{}
	deadline   time.Time
	guard      Guard
	heads      []inlineHead
	size       int
	full, done chan struct{}
	err        error
}

type headQueue struct {
	mu      sync.Mutex
	current map[<-chan struct{}]*headBatch
}

func (q *headQueue) detach(b *headBatch) {
	if q.current[b.stop] == b {
		delete(q.current, b.stop)
		close(b.full)
	}
}

// 仅合并共用取消信号与截止时间的请求，避免已到期的消费批等待其他批的写确认。
func (q *headQueue) enqueue(ctx context.Context, g Guard, h inlineHead) (*headBatch, bool) {
	stop := ctx.Done()
	deadline, _ := ctx.Deadline()
	q.mu.Lock()
	defer q.mu.Unlock()
	b := q.current[stop]
	if b != nil && (b.guard != g || b.size+len(h.body) > headBytes || !b.deadline.Equal(deadline)) {
		q.detach(b)
		b = nil
	}
	if b != nil {
		for _, prev := range b.heads {
			if prev.seq == h.seq {
				q.detach(b)
				b = nil
				break
			}
		}
	}
	lead := b == nil
	if lead {
		if q.current == nil {
			q.current = make(map[<-chan struct{}]*headBatch)
		}
		b = &headBatch{stop: stop, deadline: deadline, guard: g, full: make(chan struct{}), done: make(chan struct{})}
		q.current[stop] = b
	}
	b.heads = append(b.heads, h)
	b.size += len(h.body)
	if len(b.heads) == headLimit || b.size == headBytes {
		q.detach(b)
	}
	return b, lead
}

// 首项负责提交和唤醒。所有请求在本批结束前保留字节和空间预留。
func (s *Store) writeHead(ctx context.Context, k planKey, h inlineHead) error {
	part := s.partition(k.stream)
	b, lead := part.queue.enqueue(ctx, k.guard, h)
	if lead {
		s.flushHeads(ctx, part, k.stream, b)
	}
	<-b.done
	if err := ctx.Err(); err != nil {
		return errors.Join(err, b.err)
	}
	return b.err
}

func (s *Store) flushHeads(ctx context.Context, part *planPartition, stream string, b *headBatch) {
	defer close(b.done)
	defer func() {
		part.queue.mu.Lock()
		part.queue.detach(b)
		b.heads = nil
		part.queue.mu.Unlock()
		if recover() != nil {
			b.err = ErrAmbiguous
		}
	}()
	timer := s.clock.NewTimer(headWait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C():
	case <-b.full:
	}
	part.queue.mu.Lock()
	part.queue.detach(b)
	part.queue.mu.Unlock()
	if len(b.heads) == 1 {
		h := b.heads[0]
		b.err = s.singleHead(ctx, stream, h)
		return
	}
	last, err := s.atomicWrite(ctx, stream, b.heads)
	b.err = err
	if err == nil {
		var high int64
		for _, h := range b.heads {
			high = max(high, h.seq)
		}
		part.progress.committed(last-uint64(len(b.heads))+1, last, high)
	}
}

// nats.go v1.56 仅暴露流开关。按 JetStream atomic publish 协议逐键发送，
// 只为最后一条请求确认。中途失败不提交剩余项，未知结果由 Select 逐项读回。
func (s *Store) atomicWrite(ctx context.Context, stream string, heads []inlineHead) (uint64, error) {
	permit, err := s.request(ctx, stream, "write")
	if err != nil {
		return 0, err
	}
	defer permit.release(len(heads))
	id := s.ids.New().String()
	if !validID(id) {
		return 0, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, s.js.Options().DefaultTimeout)
	defer cancel()
	nc := s.atomicConn
	for j, h := range heads {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		msg := nats.Msg{Subject: h.subject, Data: h.body, Header: nats.Header{
			jetstream.ExpectedStreamHeader:      {stream},
			jetstream.ExpectedLastSubjSeqHeader: {"0"},
			"Nats-Batch-Id":                     {id},
			"Nats-Batch-Sequence":               {strconv.Itoa(j + 1)},
		}}
		if (j == 0 || j+1 == len(heads)) && s.blocked != nil && s.blocked() {
			return 0, mq.ErrStreamMismatch
		}
		if j+1 < len(heads) {
			if err := nc.PublishMsg(&msg); err != nil {
				return 0, errors.Join(ErrAmbiguous, err)
			}
			continue
		}
		msg.Header.Set("Nats-Batch-Commit", "1")
		reply, err := nc.RequestMsgWithContext(ctx, &msg)
		if err != nil {
			return 0, errors.Join(ErrAmbiguous, err)
		}
		return checkBatchAck(reply.Data, stream, id, uint64(len(heads)))
	}
	return 0, ErrInvalid
}

func checkBatchAck(data []byte, stream, id string, count uint64) (uint64, error) {
	var ack struct {
		Stream    string              `json:"stream"`
		Sequence  uint64              `json:"seq"`
		Duplicate bool                `json:"duplicate"`
		Batch     string              `json:"batch"`
		Count     uint64              `json:"count"`
		Error     *jetstream.APIError `json:"error"`
	}
	if err := json.Unmarshal(data, &ack); err != nil {
		return 0, fmt.Errorf("%w: 解码批量确认: %w", ErrAmbiguous, err)
	}
	if ack.Error != nil {
		return 0, writeError(ack.Error)
	}
	if ack.Stream != stream || ack.Batch != id || ack.Count != count || ack.Duplicate ||
		ack.Sequence < count || ack.Sequence > math.MaxInt64 {
		return 0, ErrAmbiguous
	}
	return ack.Sequence, nil
}
