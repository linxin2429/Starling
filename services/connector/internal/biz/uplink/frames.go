package uplink

import (
	"context"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/otelx"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// 封帧条件，先到先封。单条上限加上封帧长度不超过 768 KiB，即使完全不可压缩也低于 NATS 的 max_payload。
const (
	frameWait    = 10 * time.Millisecond
	frameEntries = 256
	frameBytes   = 512 << 10
	entryBytes   = 256 << 10
	// entryOverhead 覆盖一条上报在帧内的字段标签与长度。
	entryOverhead = 16
)

// buffer 是一个分区正在接收上报的帧。封帧时摘下整个对象，之后到达的上报进入新的帧。
type buffer struct {
	mu   sync.Mutex
	open *frame
}

type frame struct {
	items []item
	size  int
	full  chan struct{}
}

// item 是帧中的一条上报。每条恰好得到一次结果，并归还一次名额。QoS0 没有确认队列，stream 为空。
type item struct {
	entry  biz.FrameEntry
	budget *Budget
	settle func(biz.Result)
	stream *Stream
	slot   *entry
}

// telemetryReport 判断报文是否为进入遥测日志的三类上报。QoS2 与遗嘱走同步提交，不经过这里。
func telemetryReport(e *biz.Envelope) bool {
	info, err := topic.Classify(e.Message.Topic)
	if err != nil || info.Direction != topic.DirectionUp ||
		info.ProductKey != e.Session.ProductKey || info.DeviceName != e.Session.DeviceName {
		return false
	}
	return info.Kind == topic.KindPropertyPost || info.Kind == topic.KindEventPost || info.Kind == topic.KindBatchPost
}

// enframe 把已取得名额的常规遥测放入分区缓冲。返回 false 时没有任何副作用，调用方改走 UPLINK。
// 校验失败与超长的上报也由 UPLINK 路径统一记录和应答。
func (s *Service) enframe(ctx context.Context, part int, e *biz.Envelope, budget *Budget,
	stream *Stream, slot *entry,
) bool {
	if s.frames == nil || !s.parts.states[part].framing.Load() || !telemetryReport(e) {
		return false
	}
	start := s.clock.Now()
	encoded, err := s.frames.Encode(ctx, e)
	if err != nil {
		return false
	}
	size := len(encoded.Envelope) + len(encoded.Traceparent) + entryOverhead
	if size > entryBytes {
		return false
	}
	qos := e.Message.QoS
	settle := func(result biz.Result) {
		s.Record(qos, result)
		metrics.ObserveCtx(ctx, s.metrics.CommitDuration, s.clock.Since(start).Seconds())
	}

	b := &s.buffers[part]
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.open
	if f == nil {
		f = &frame{full: make(chan struct{})}
		// 每帧一个协程，由任务组等待它结束。节点关闭时立即封帧发出。
		//nolint:contextcheck // 一帧含多条连接的上报，生命周期不属于其中任何一条
		if !s.tasks.Go(func() { s.commitFrame(part, f) }) {
			return false
		}
		b.open = f
	}
	s.parts.begin(part, framed, 1)
	f.items = append(f.items, item{entry: encoded, budget: budget, settle: settle, stream: stream, slot: slot})
	f.size += size
	if len(f.items) >= frameEntries || f.size >= frameBytes {
		b.open = nil
		close(f.full)
	}
	return true
}

// commitFrame 负责一帧从等待封帧到归还名额的全过程。
func (s *Service) commitFrame(part int, f *frame) {
	items := s.detach(part, f)
	ctx, span := otelx.Tracer("connector").Start(context.Background(), "telemetry.frame")
	defer span.End()
	a := attempts{part: part, lane: framed}
	result := s.sendFrame(ctx, &a, items)
	s.metrics.Frames.WithLabelValues(string(result)).Inc()
	s.answer(items, result)
	if a.future != nil {
		// 时限先到。名额保留到这次尝试结束，与逐条提交相同。
		select {
		case err := <-a.future:
			s.parts.observe(part, framed, err)
		case <-s.tasks.Done():
		}
	}
	for i := range items {
		s.parts.begin(part, framed, -1)
		items[i].budget.Release(part)
	}
}

// detach 等到封帧条件成立，再从缓冲中摘下这一帧。摘下后不会再有上报加入。
func (s *Service) detach(part int, f *frame) []item {
	wait := s.clock.NewTimer(frameWait)
	defer wait.Stop()
	select {
	case <-wait.C():
	case <-f.full:
	case <-s.tasks.Done():
	}
	b := &s.buffers[part]
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.open == f {
		b.open = nil
	}
	return f.items
}

// sendFrame 反复发送同一帧。节点关闭时仍等待首次尝试的结果，最长为单次尝试的时限，但不再重试。
func (s *Service) sendFrame(ctx context.Context, a *attempts, items []item) biz.Result {
	entries := make([]biz.FrameEntry, len(items))
	for i := range items {
		// 封帧后只保留压缩结果，不再持有各条上报的正文。
		entries[i], items[i].entry = items[i].entry, biz.FrameEntry{}
	}
	sealed, err := s.frames.Seal(ctx, a.part, entries)
	if err != nil {
		return verdict(err)
	}
	a.once = s.parts.begin(a.part, framed, 0)
	a.deadline = s.clock.Now().Add(s.window(a.once))
	a.send = func() <-chan error { return sealed.Send(ctx) }
	a.future = a.send()
	return s.retry(ctx, a, nil)
}

// answer 把整帧的结果交给每条上报。确认由各连接自己的协程写出，写不动的连接不影响同帧的其他连接。
func (*Service) answer(items []item, result biz.Result) {
	acks := make(map[*Stream][]*entry)
	for i := range items {
		items[i].settle(result)
		if stream := items[i].stream; stream != nil {
			acks[stream] = append(acks[stream], items[i].slot)
		}
	}
	for stream, slots := range acks {
		write := func() {
			for _, slot := range slots {
				stream.complete(slot, biz.Ack{Result: result})
			}
		}
		if !stream.service.tasks.Go(write) {
			write()
		}
	}
}
