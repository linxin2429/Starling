package data

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

var errPlanStopped = errors.Join(biz.ErrProcessing, errors.New("processor: 计划空间进入补全保留区"))

const (
	ordinaryBudget  = 128 << 20
	exclusiveBudget = 512 << 20
	planBatchBytes  = 8 << 20
	planChunkBytes  = 512 << 10
	maxEventBytes   = 1 << 20
)

// maxPlanBytes 按协议上界复核启动时的独占预算。事件限额已含业务头和 subject，
// 每项再给 protobuf 封装与摘要 1 KiB。固定元数据留 4 KiB，回复和原始请求各按
// 设备报文上限算，另计丢弃的标识符列表与各分区的最大序号。
func maxPlanBytes(partitions int) int {
	const perItem = maxEventBytes + 1024 + tsl.MaxIdentifierLen + 16
	const fixed = 4096 + 2*alink.MaxPayloadBytes
	return maxOutputs*perItem + fixed + 10*partitions
}

// planBudget 按进程限制全部分区持有的字节，超大单项有且只有一个独占名额。
type planBudget struct {
	mu                  sync.Mutex
	ordinary, exclusive int
	needOrdinary        int
	needExclusive       bool
	metrics             *Metrics
	gates               []*biz.Gate
}

func (b *planBudget) update() {
	if b.ordinary+b.needOrdinary <= ordinaryBudget {
		b.needOrdinary = 0
	}
	if b.exclusive == 0 {
		b.needExclusive = false
	}
	paused := b.needOrdinary > 0 || b.needExclusive
	b.metrics.planMemory.WithLabelValues("ordinary").Set(float64(b.ordinary))
	b.metrics.planMemory.WithLabelValues("exclusive").Set(float64(b.exclusive))
	for _, gate := range b.gates {
		gate.Set("plan_memory", paused)
	}
}

// planBuffer 的末个引用可能由 NATS 的异步确认回调释放。
// 业务方超时返回不能提前归还仍由网络层持有的原字节。
type planBuffer struct {
	budget              *planBudget
	refs                atomic.Int64
	ordinary, exclusive int
}

func (b *planBudget) buffer() *planBuffer {
	buf := &planBuffer{budget: b}
	buf.refs.Store(1)
	return buf
}

func (buf *planBuffer) reserve(n int) error {
	if n <= 0 || n > exclusiveBudget {
		return biz.ErrEventInvalid
	}
	b := buf.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case n <= planBatchBytes && n <= ordinaryBudget-b.ordinary:
		b.ordinary += n
		buf.ordinary += n
	case n > planBatchBytes && b.exclusive == 0:
		b.exclusive, buf.exclusive = n, n
	default:
		b.metrics.failIngest("pressure")
		if n > planBatchBytes {
			b.needExclusive = true
		} else {
			b.needOrdinary = max(n, b.needOrdinary)
		}
		b.update()
		return biz.ErrProcessing
	}
	b.update()
	return nil
}

func (buf *planBuffer) retain() func() {
	buf.refs.Add(1)
	return buf.release
}

func (buf *planBuffer) release() {
	if buf.refs.Add(-1) != 0 {
		return
	}
	b := buf.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ordinary -= buf.ordinary
	b.exclusive -= buf.exclusive
	b.update()
}

// planSpace 的 charged 是上次采样后已完成的本机写入，reserved 是尚在途的预留。
// 模糊失败也先计入用量，下一次从流主节点采样后再修正。
type planSpace struct {
	mu                sync.Mutex
	usage             mq.StreamUsage
	reserved, charged uint64
}

func (p *planSpace) sample(usage mq.StreamUsage) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.usage, p.charged = usage, 0
}

func (p *planSpace) reserve(size int, continuation bool) (func(), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if size < 1 || size > exclusiveBudget || !p.usage.HasLeader || p.usage.MaxBytes == 0 {
		return nil, biz.ErrProcessing
	}
	// 每片预留索引、摘要和头开销。首次选择还为最早未决项的后续解码、应答留出余量。
	n := uint64(size + (2+(size-1)/planChunkBytes)*1024)
	capacity := p.usage.MaxBytes
	free := capacity - min(capacity, p.usage.Bytes)
	for _, cost := range []uint64{p.reserved, p.charged, n} {
		if free < cost {
			return nil, biz.ErrProcessing
		}
		free -= cost
	}
	if !continuation {
		ratio := float64(capacity-free-n) / float64(capacity)
		if ratio >= 0.8 || free < min(exclusiveBudget+2<<20, capacity/5) {
			return nil, errPlanStopped
		}
		if ratio >= 0.7 && p.reserved > 0 {
			return nil, biz.ErrProcessing
		}
	}
	p.reserved += n
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.reserved -= n
		p.charged += n
	}, nil
}
