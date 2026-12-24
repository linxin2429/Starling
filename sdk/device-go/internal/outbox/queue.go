package outbox

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

// Config 定义队列容量、确认时限和写出速率。
type Config struct {
	Legacy                                         bool
	MaxMessages, MaxBytes, MaxInflight, ReplySlots int
	Rate, Burst, ByteRate, ByteBurst               int
	PubackTimeout, ReplyTimeout                    time.Duration
	Hooks                                          *events.Hooks
}

// Message 是不可变的待发字节和配对信息。
type Message struct {
	Topic, Method, ID string
	Payload           []byte
	WaitReply         bool
}

type stage int

const (
	queued stage = iota
	sent
	waiting
	complete
)

type entry struct {
	Message
	response         bool
	size             int
	stage            stage
	retryCause       string
	receipt          events.Receipt
	ready, started   time.Time
	early            *alink.Reply
	retries          int
	done             func(*events.Receipt, error)
	unwatch          func() bool
	suspect          bool
	failures, trials int
	generation       uint64
}

type lastSent struct {
	id string
	at time.Time
}

// Queue 可在 Run 之外接收上报。只有 Run 驱动 Pump 和连接切换，其他路径均由锁保护。
type Queue struct {
	mu                            sync.Mutex
	cfg                           Config
	items                         []*entry
	reports, reportBytes          int
	slots, replyBytes             int
	count, bytes                  bucket
	last                          map[string]lastSent
	wake                          chan struct{}
	conn                          transport.Conn
	maxPacket, maxPending, flight int
	acks                          sync.WaitGroup
	writing                       atomic.Bool
	draining                      bool
	pauseUntil                    time.Time
	pauses                        int
	generation                    uint64
	isolate                       isolation
	jitter                        func() float64
}

// New 创建空队列，未上线时同样可以接收上报。
func New(cfg Config) *Queue {
	return &Queue{
		cfg: cfg, maxPacket: alink.MaxPayloadBytes, jitter: rand.Float64,
		count: newBucket(cfg.Rate, cfg.Burst), bytes: newBucket(cfg.ByteRate, cfg.ByteBurst),
		wake: make(chan struct{}, 1),
	}
}

// Pending 返回仍在排队、等待确认或等待应答的条数。
func (q *Queue) Pending() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// Fits 报告 QoS1 报文能否满足当前连接的大小限制。
func (q *Queue) Fits(name string, data []byte) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return transport.PacketBytes(name, len(data), q.cfg.Legacy, false) <= q.maxPacket
}

func (q *Queue) notify() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

type result struct {
	receipt *events.Receipt
	err     error
}

// Submit 接收一个已编码的上报，调用方取消时由 AfterFunc 移出。排队期间不保留等待协程。
func (q *Queue) Submit(ctx context.Context, m Message, done func(*events.Receipt, error)) (*events.Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e := q.newEntry(m)
	q.mu.Lock()
	if e.size > q.maxPacket {
		q.mu.Unlock()
		return nil, events.ErrPayloadTooLarge
	}
	if q.reports >= q.cfg.MaxMessages || q.reportBytes+e.size > q.cfg.MaxBytes {
		q.mu.Unlock()
		return nil, events.ErrOutboxFull
	}
	var syncResult chan result
	if done == nil {
		syncResult = make(chan result, 1)
		done = func(r *events.Receipt, err error) { syncResult <- result{r, err} }
	}
	e.done = done
	e.unwatch = context.AfterFunc(ctx, func() { q.cancel(e, ctx.Err()) })
	q.reports++
	q.reportBytes += e.size
	q.items = append(q.items, e)
	q.mu.Unlock()
	q.notify()
	if syncResult == nil {
		return &events.Receipt{ID: m.ID}, nil
	}
	r := <-syncResult
	return r.receipt, r.err
}

func (q *Queue) newEntry(m Message) *entry {
	return &entry{
		Message: m, size: transport.PacketBytes(m.Topic, len(m.Payload), q.cfg.Legacy, false),
		receipt: events.Receipt{ID: m.ID},
	}
}

func (q *Queue) cancel(e *entry, err error) {
	q.mu.Lock()
	if e.receipt.Attempts > 0 && !e.receipt.Committed {
		err = errors.Join(events.ErrOutcomeUnknown, err)
	}
	notify := q.finish(e, err)
	q.mu.Unlock()
	q.notify()
	if notify != nil {
		notify()
	}
}

// Reserve 在执行下行前预留独立名额，避免已执行的结果被上报积压挤掉。
func (q *Queue) Reserve() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.slots >= q.cfg.ReplySlots || q.replyBytes >= 1<<20 {
		return false
	}
	q.slots++
	return true
}

// Release 归还不需要应答的下行临时占用的名额。
func (q *Queue) Release() {
	q.mu.Lock()
	q.slots--
	q.mu.Unlock()
	q.notify()
}

// Respond 将预留名额转为待发应答。同一条已排队的应答不会再次入队。
func (q *Queue) Respond(topic, method, id string, data []byte) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.notify()
	if id != "" {
		for _, e := range q.items {
			if e.response && e.Topic == topic && e.ID == id {
				q.slots--
				return false
			}
		}
	}
	e := q.newEntry(Message{Topic: topic, Method: method, ID: id, Payload: data})
	e.response = true
	q.items = append(q.items, e)
	q.replyBytes += e.size
	return true
}

// finish 在锁内把条目移出队列，返回要在锁外执行的回调。只有首次终结能取得回调。
func (q *Queue) finish(e *entry, err error) func() {
	if e.stage == complete {
		return nil
	}
	e.stage = complete
	idx := slices.Index(q.items, e)
	q.items = slices.Delete(q.items, idx, idx+1)
	if e.response {
		q.replyBytes -= e.size
		q.slots--
	} else {
		q.reportBytes -= e.size
		q.reports--
		e.unwatch()
	}
	receipt := e.receipt
	outcome := events.UplinkResult{ID: e.ID, Method: e.Method, Topic: e.Topic, Receipt: &receipt, Err: err}
	if receipt.Reply != nil {
		outcome.ReplyLatency = time.Since(e.started)
	}
	return func() {
		if h := q.cfg.Hooks.UplinkDone; h != nil {
			h(outcome)
		}
		if e.done != nil {
			e.done(&receipt, err)
		}
	}
}
