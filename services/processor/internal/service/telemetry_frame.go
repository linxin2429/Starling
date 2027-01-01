package service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/trace"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type frame = eventv1.TelemetryFrame

const (
	// decodeFrames 是一次并行解码的原始帧数。压缩比可能很高，分批解码才能限制内存。
	decodeFrames  = 32
	decodeWorkers = 4
)

// frameSize 是一帧压缩前的目标长度。压缩后仍超过上限时再对半拆分。
const frameSize = 1 << 20

// frameCorrupted 是整个原始帧无法解码时的原因标识，这时租户未知。
const frameCorrupted = "frame_corrupted"

// entry 是原始日志中的一条上报。reason 非空表示无法解码，按隔离处理。
type entry struct {
	at          telemetry.Source
	envelope    biz.Envelope
	traceparent string
	reason      string
	raw         *mq.Message // 整帧损坏时保留原消息
}

// parentOf 还原被采样的上报的追踪上下文。缺失或非法时返回 nil，不能把本批的 span 当成来信的父链路。
func parentOf(ctx context.Context, raw string) *trace.SpanContext {
	if raw == "" {
		return nil
	}
	ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	sc := trace.SpanContextFromContext(mq.ExtractTrace(ctx, nats.Header{mq.HeaderTraceparent: []string{raw}}))
	if !sc.IsValid() {
		return nil
	}
	return &sc
}

// framer 在原始帧、信封与标准化帧之间转换。
type framer struct {
	decoder decoder
	builder *mq.Builder
}

// split 解码一个原始帧。整帧损坏时返回一条占位，使来源终点能够越过它。
func (f framer) split(ctx context.Context, p int, m *telemetry.Message) []entry {
	seq := int64(m.Sequence) //nolint:gosec // 序号在 Bounds 与服务端都不超过 MaxInt64
	body, err := telemetry.DecodeUplink(&m.Message)
	if err != nil || m.Subject != mq.TelemetryRawSubject(p) {
		return []entry{{at: telemetry.Source{Sequence: seq, Last: true}, reason: frameCorrupted, raw: &m.Message}}
	}
	out := make([]entry, len(body.GetEntries()))
	for i, item := range body.GetEntries() {
		e := &out[i]
		e.at = telemetry.Source{Sequence: seq, Index: int32(i), Last: i == len(out)-1}
		e.traceparent = item.GetTraceparent()
		env, err := f.decoder.payload(item.GetEnvelope())
		if err != nil || mq.Partition(env.DeviceID, f.decoder.partitions) != p {
			e.reason, e.envelope = "envelope_invalid", biz.Envelope{Bytes: item.GetEnvelope()}
			continue
		}
		position := biz.SourcePosition{Epoch: f.decoder.sourceEpoch, Partition: f.decoder.partitions + p, Sequence: seq}
		env.Delivery = &biz.InputPosition{SourcePosition: position, PhysicalSequence: seq}
		env.TraceParent = parentOf(ctx, e.traceparent)
		e.envelope = env
	}
	return out
}

// dead 还原为 UPLINK 上的消息，修复原因后可以直接重放到现有链路。整帧损坏时保存原消息，只供排查。
func (f framer) dead(ctx context.Context, p int, e *entry) (*mq.Message, error) {
	if e.raw != nil {
		return e.raw, nil
	}
	if e.envelope.MID == uuid.Nil {
		return &mq.Message{Subject: mq.UplinkSubject(p), Header: nats.Header{}, Data: e.envelope.Bytes}, nil
	}
	msg, err := f.builder.Build(ctx, &mq.Event{
		Subject: mq.UplinkSubject(p), Type: mq.CETypeUplinkReceived, ID: e.envelope.MID,
		Tenant: e.envelope.TenantID, Time: e.envelope.ReceiveTime, Data: e.envelope.Bytes,
	})
	if err != nil {
		return nil, fmt.Errorf("processor: 还原隔离的信封: %w", err)
	}
	delete(msg.Header, mq.HeaderTraceparent)
	if e.traceparent != "" {
		msg.Header[mq.HeaderTraceparent] = []string{e.traceparent}
	}
	return &mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data}, nil
}

// cut 返回下一帧包含的上报数，至少一条。
func cut(results []biz.Assessment) int {
	size, records := 0, 0
	for i := range results {
		for _, body := range results[i].Records {
			size += len(body)
		}
		records += len(results[i].Records)
		if i > 0 && (size > frameSize || records > biz.TelemetryBatch) {
			return i
		}
	}
	return min(len(results), biz.TelemetryBatch)
}

func assemble(entries []entry, results []biz.Assessment) *frame {
	f := &frame{Through: position(entries[len(entries)-1].at)}
	for i := range results {
		e, a := &entries[i], &results[i]
		for _, body := range a.Records {
			f.Records = append(f.Records, &eventv1.TelemetryRecord{
				Event: body, Traceparent: e.traceparent, Sequence: e.at.Sequence, Index: e.at.Index,
			})
		}
		if a.Conclusion != biz.Accepted {
			f.Outcomes = append(f.Outcomes, outcome(e, a))
		}
	}
	return f
}

func position(s telemetry.Source) *eventv1.TelemetrySource {
	return &eventv1.TelemetrySource{Sequence: s.Sequence, Index: s.Index, Last: s.Last}
}

func outcome(e *entry, a *biz.Assessment) *eventv1.TelemetryOutcome {
	o := &eventv1.TelemetryOutcome{
		Sequence: e.at.Sequence, Index: e.at.Index, Conclusion: conclusionOf(a.Conclusion),
		Code: int32(a.Code), Reason: a.Reason, Field: a.Field, Dropped: a.Dropped,
	}
	if e.raw != nil {
		o.Conclusion = eventv1.TelemetryOutcome_CONCLUSION_FRAME_ISOLATED
	}
	if e.envelope.MID != uuid.Nil {
		id := &e.envelope
		o.Mid, o.TenantId = id.MID.String(), id.TenantID.String()
		o.ProductId, o.DeviceId = id.ProductID.String(), id.DeviceID.String()
	}
	return o
}

func conclusionOf(c biz.Conclusion) eventv1.TelemetryOutcome_Conclusion {
	switch c {
	case biz.Partial:
		return eventv1.TelemetryOutcome_CONCLUSION_PARTIAL
	case biz.Repeated:
		return eventv1.TelemetryOutcome_CONCLUSION_DUPLICATE
	case biz.Rejected:
		return eventv1.TelemetryOutcome_CONCLUSION_REJECTED
	case biz.Empty:
		return eventv1.TelemetryOutcome_CONCLUSION_EMPTY
	default:
		return eventv1.TelemetryOutcome_CONCLUSION_ISOLATED
	}
}

func parseConclusion(c eventv1.TelemetryOutcome_Conclusion) biz.Conclusion {
	switch c {
	case eventv1.TelemetryOutcome_CONCLUSION_PARTIAL:
		return biz.Partial
	case eventv1.TelemetryOutcome_CONCLUSION_DUPLICATE:
		return biz.Repeated
	case eventv1.TelemetryOutcome_CONCLUSION_REJECTED:
		return biz.Rejected
	case eventv1.TelemetryOutcome_CONCLUSION_EMPTY:
		return biz.Empty
	default:
		return biz.Isolated
	}
}

// deadEntry 是一条需要转入死信的上报。
type deadEntry struct {
	entry  entry
	reason string
}

// restore 由已提交的帧还原每条上报的结论。results 只补充帧中没有的计数和调试开关。
func restore(f *frame, entries []entry, results []biz.Assessment) ([]biz.Settlement, []deadEntry, error) {
	items := make([]biz.Settlement, 0, len(entries))
	var dead []deadEntry
	records, outcomes := f.GetRecords(), f.GetOutcomes()
	for i := range entries {
		e := &entries[i]
		s := biz.Settlement{Envelope: e.envelope}
		if results != nil {
			s.Assessment = results[i]
		}
		s.Conclusion, s.Code, s.Records = biz.Accepted, alink.CodeOK, nil
		for ; len(records) > 0 && at(records[0], e); records = records[1:] {
			out, err := output(records[0].GetEvent())
			if err != nil {
				return nil, nil, err
			}
			s.Outputs = append(s.Outputs, out)
		}
		if len(outcomes) > 0 && at(outcomes[0], e) {
			o := outcomes[0]
			outcomes = outcomes[1:]
			s.Conclusion, s.Code = parseConclusion(o.GetConclusion()), alink.Code(o.GetCode())
			s.Reason, s.Field, s.Dropped = o.GetReason(), o.GetField(), o.GetDropped()
		}
		if s.Conclusion == biz.Isolated {
			dead = append(dead, deadEntry{*e, s.Reason})
		}
		items = append(items, s)
	}
	if len(records)+len(outcomes) > 0 {
		return nil, nil, fmt.Errorf("%w: 帧内容与原始帧不对应", telemetry.ErrLost)
	}
	return items, dead, nil
}

func at(v interface {
	GetSequence() int64
	GetIndex() int32
}, e *entry,
) bool {
	return v.GetSequence() == e.at.Sequence && v.GetIndex() == e.at.Index
}

func output(event []byte) (biz.Output, error) {
	id, err := telemetry.ParseIdentity(event)
	if err != nil {
		return biz.Output{}, fmt.Errorf("processor: 已提交的事件: %w", err)
	}
	return biz.Output{
		MID: id.MID, EventTime: id.EventTime, Body: event,
		Property: id.Type == eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
	}, nil
}

// rawReader 按次序读取原始日志，跳过起始帧中已处理的部分。
type rawReader struct {
	frames   framer
	follower *telemetry.Follower
	clock    clock.Clock
	p        int
	from     telemetry.Source
	// waiting 是尚未解码的原始帧。
	waiting []telemetry.Message
	entries []entry
	failed  error // 已解码的部分交出之后再报告
	// pending 是最近读到的一批之后服务端还没有发出的帧数，written 是这批末帧的写入时间。
	pending uint64
	written time.Time
}

// expired 用于只取已经到达的帧，不等待。
var expired = func() <-chan time.Time {
	c := make(chan time.Time)
	close(c)
	return c
}()

// open 从 from 之后开始读取。until 是必须仍能读到的原始帧。
func (l *lane) open(ctx context.Context, from telemetry.Source, until int64) (*rawReader, error) {
	call, cancel := context.WithTimeout(ctx, stepBudget)
	defer cancel()
	b, err := l.t.Log.Bounds(call, mq.StreamTelemetryRaw, l.p)
	if err != nil {
		return nil, err
	}
	if b.Last < uint64(max(from.Sequence, until, 0)) {
		// 同名重建后序号重新开始。继续等待会一直没有输出，也不能当作已经处理。
		return nil, fmt.Errorf("%w: 末尾 %d，需要读到 %d", errRawLost, b.Last, max(from.Sequence, until))
	}
	f, err := l.t.Log.Follow(call, mq.StreamTelemetryRaw, l.p, uint64(max(from.Complete(), 0)))
	if err != nil {
		return nil, fmt.Errorf("processor: 从 %s 之后读取原始日志: %w", from, err)
	}
	return &rawReader{frames: l.t.frames, follower: f, clock: l.t.Clock, p: l.p, from: from}, nil
}

func (r *rawReader) close() { r.follower.Close() }

// next 等待至少一条尚未处理的上报，再合并已经到达的部分，至多 limit 条。wait 内没有新帧时返回空。
func (r *rawReader) next(ctx context.Context, wait time.Duration, limit int) ([]entry, error) {
	size := 0
	for r.failed == nil && len(r.entries) < limit && size < readBytes {
		if len(r.waiting) == 0 {
			timer := r.clock.NewTimer(wait)
			stop := timer.C()
			if len(r.entries) > 0 {
				stop = expired
			}
			msgs, err := r.follower.Next(ctx, stop, readFrames, readBytes)
			timer.Stop()
			r.failed = err
			if len(msgs) == 0 {
				break
			}
			r.waiting = msgs
			last := &msgs[len(msgs)-1]
			r.pending, r.written = last.Pending, last.Time()
		}
		size += r.decode(ctx)
	}
	if len(r.entries) == 0 && r.failed != nil {
		return nil, r.failed
	}
	n := min(limit, len(r.entries))
	out := r.entries[:n:n]
	r.entries = r.entries[n:]
	return out, nil
}

// behind 返回还没有处理完的原始帧数，只交出一部分的帧也计入。
func (r *rawReader) behind() uint64 {
	n := r.pending + uint64(len(r.waiting))
	for i := range r.entries {
		if i == 0 || r.entries[i].at.Sequence != r.entries[i-1].at.Sequence {
			n++
		}
	}
	return n
}

// decode 并行解码若干原始帧，按次序放入缓冲，返回信封的总长度。
func (r *rawReader) decode(ctx context.Context) (size int) {
	frames := r.waiting[:min(decodeFrames, len(r.waiting))]
	r.waiting = r.waiting[len(frames):]
	lists := make([][]entry, len(frames))
	var next atomic.Int64
	work := func() {
		for i := int(next.Add(1)) - 1; i < len(frames); i = int(next.Add(1)) - 1 {
			lists[i] = r.frames.split(ctx, r.p, &frames[i])
		}
	}
	var group sync.WaitGroup
	for range min(decodeWorkers, len(frames)) - 1 {
		group.Go(work)
	}
	work()
	group.Wait()
	for _, list := range lists {
		for i := range list {
			size += len(list[i].envelope.Bytes)
			if r.from.Before(list[i].at) {
				r.entries = append(r.entries, list[i])
			}
		}
	}
	return size
}

// through 读取到 until 为止的全部上报，用于接管后补做末帧的动作。
func (r *rawReader) through(ctx context.Context, until telemetry.Source) ([]entry, error) {
	var out []entry
	for {
		entries, err := r.next(ctx, stepBudget, biz.TelemetryBatch)
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			return nil, fmt.Errorf("processor: 等待原始帧 %s 超时", until)
		}
		for i := range entries {
			if until.Before(entries[i].at) {
				return out, nil
			}
			out = append(out, entries[i])
			if entries[i].at == until {
				return out, nil
			}
		}
	}
}
