package workflow

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// frameEngine 记录求值次序，并按 mid 或设备返回指定的结果。
type frameEngine struct {
	capture
	mu      sync.Mutex
	seen    []wf.Input
	outcome map[string]func() error
	device  map[uuid.UUID]func() error
}

func (e *frameEngine) Process(_ context.Context, in wf.Input) (wf.CommitResult, error) {
	e.mu.Lock()
	e.seen = append(e.seen, in)
	fn := e.outcome[in.Envelope.MID]
	if fn == nil {
		fn = e.device[uuid.MustParse(in.Envelope.DeviceID)]
	}
	e.mu.Unlock()
	if fn != nil {
		return wf.CommitResult{}, fn()
	}
	return wf.CommitResult{}, nil
}

func (e *frameEngine) order() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.seen))
	for i := range e.seen {
		out[i] = e.seen[i].Envelope.MID
	}
	return out
}

// gapRecord 的 device 为空表示按整个分区登记。
type gapRecord struct {
	from, to uint64
	reason   observe.GapReason
	device   string
}

type frameJournal struct {
	mu   sync.Mutex
	gaps []gapRecord
	fail error
}

func (j *frameJournal) LoseFrames(
	_ context.Context, _ int, from, to uint64, reason observe.GapReason, owners []wf.SourceOwner,
) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fail != nil {
		return j.fail
	}
	devices := make([]string, len(owners))
	for i := range owners {
		devices[i] = owners[i].DeviceID
	}
	j.gaps = append(j.gaps, gapRecord{from, to, reason, strings.Join(devices, ",")})
	return nil
}

type deadRecord struct {
	frame     uint64
	index     int32
	replay    int
	delivered int
	reason    string
}

type deadLetters struct {
	mu   sync.Mutex
	sent []deadRecord
	fail error
}

func (d *deadLetters) DeadLetter(
	_ context.Context, _ string, _ int, frame uint64, item *eventv1.TelemetryRetryItem, replay, delivered int,
	reason string,
) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.fail != nil {
		return d.fail
	}
	d.sent = append(d.sent, deadRecord{frame, item.GetIndex(), replay, delivered, reason})
	return nil
}

type frameRig struct {
	*Frames
	clk     *clock.Fake
	engine  *frameEngine
	journal *frameJournal
	dead    *deadLetters
	full    bool
	sick    error
}

func newFrameRig() *frameRig {
	r := &frameRig{
		clk:     clock.NewFake(now()),
		engine:  &frameEngine{outcome: map[string]func() error{}, device: map[uuid.UUID]func() error{}},
		journal: &frameJournal{}, dead: &deadLetters{},
	}
	r.Frames = NewFrames(FrameOptions{
		Ingress: &Ingress{Engine: r.engine, Partitions: 1}, Journal: r.journal, Dead: r.dead, Clock: r.clk,
		Logger: slog.New(slog.DiscardHandler),
		Full:   func() bool { return r.full }, Healthy: func(context.Context) error { return r.sick },
	})
	return r
}

// record 构造一条属性记录，来源分区为 P+p。
func (*frameRig) record(t *testing.T, device uuid.UUID) (*eventv1.TelemetryRecord, string) {
	t.Helper()
	ev := propertyEvent().Payload.(*eventv1.DeviceEvent)
	ev.DeviceId = device.String()
	ev.GetProperty().SourcePartition = new(uint32(1))
	body, err := proto.Marshal(ev)
	require.NoError(t, err)
	return &eventv1.TelemetryRecord{Event: body, Sequence: 1}, ev.GetMid()
}

// frame 构造一帧，写入时刻晚于认领。
func (r *frameRig) frame(t *testing.T, seq uint64, devices ...uuid.UUID) (telemetry.Frame, []string) {
	t.Helper()
	f := &eventv1.TelemetryFrame{}
	mids := make([]string, len(devices))
	for i, id := range devices {
		rec, mid := r.record(t, id)
		f.Records, mids[i] = append(f.Records, rec), mid
	}
	return telemetry.Frame{TelemetryFrame: f, Sequence: seq, Written: r.clk.Now().Add(time.Minute)}, mids
}

// handle 处理一批并断言没有记录交还给读者。
func (r *frameRig) handle(t *testing.T, frames ...telemetry.Frame) {
	t.Helper()
	out, err := r.Handle(t.Context(), 0, frames)
	require.NoError(t, err)
	require.Len(t, out, len(frames))
	for _, items := range out {
		require.Empty(t, items, "规则读者没有重试流，不能返回失败")
	}
}

func (r *frameRig) settle(t *testing.T) uint64 {
	t.Helper()
	held, err := r.Settle(t.Context(), 0)
	require.NoError(t, err)
	return held
}

func single() error  { return errorx.Internal(errorx.ReasonInternal, "单条失败") }
func outside() error { return errorx.Unavailable(errorx.ReasonUnavailable, "依赖不可用") }

// times 使前 n 次调用失败。
func times(n int) func() error {
	var calls atomic.Int64
	return func() error {
		if calls.Add(1) <= int64(n) {
			return single()
		}
		return nil
	}
}

// 某条失败后，同设备的后续记录跨帧、跨批排队，其他设备照常处理。前面的有结论后立即按次序处理其余记录。
func TestFramesHoldDeviceOrder(t *testing.T) {
	r := newFrameRig()
	a, b := idgen.New(), idgen.New()
	first, m1 := r.frame(t, 1, a, b, a, b)
	second, m2 := r.frame(t, 2, a, b)
	r.engine.outcome[m1[0]] = times(2)
	r.handle(t, first, second)
	require.ElementsMatch(t, []string{m1[0], m1[1], m1[3], m2[1]}, r.engine.order())
	require.Less(t, slices.Index(r.engine.order(), m1[1]), slices.Index(r.engine.order(), m1[3]))
	for _, in := range r.engine.seen {
		require.Equal(t, "TELEMETRY_0", in.Position.Stream)
		require.False(t, in.Redelivered)
	}
	require.EqualValues(t, 1, r.settle(t), "位置停在最早一条保留的记录之前")
	require.Len(t, r.engine.order(), 4, "没有到期时不重试")

	r.engine.seen = nil
	third, m3 := r.frame(t, 3, b, a)
	r.handle(t, third)
	require.Equal(t, []string{m3[0]}, r.engine.order(), "下一批的同设备记录也排在后面")
	r.clk.Advance(time.Second)
	require.EqualValues(t, 1, r.settle(t))
	require.True(t, r.engine.seen[1].Redelivered, "上次结果不明，先核对是否已提交")
	r.clk.Advance(time.Second - 1)
	require.EqualValues(t, 1, r.settle(t))
	r.clk.Advance(time.Second + 1)
	require.Zero(t, r.settle(t))
	require.Equal(t, []string{m3[0], m1[0], m1[0], m1[2], m2[0], m3[1]}, r.engine.order())
	require.False(t, r.engine.seen[3].Redelivered)
	require.EqualValues(t, 2, r.engine.seen[4].Position.Sequence)

	fourth, m4 := r.frame(t, 4, a)
	r.handle(t, fourth)
	require.Equal(t, m4[0], r.engine.order()[6], "队列清空后直接处理")
	require.Empty(t, r.dead.sent)
	require.Empty(t, r.journal.gaps)
}

// 位置停在保留的记录之前，接管者会重读更晚的帧。认领之前写入的帧都可能处理过，要先核对是否已提交。
// 上次持有时的队列不能沿用，否则重读后同一条记录会处理两次。
func TestFramesReloadAfterClaim(t *testing.T) {
	r := newFrameRig()
	a, b := idgen.New(), idgen.New()
	first, mids := r.frame(t, 1, a, b)
	first.Written = r.clk.Now().Add(-time.Minute)
	r.engine.outcome[mids[0]] = times(1)
	r.handle(t, first)
	require.True(t, r.engine.seen[0].Redelivered)
	require.EqualValues(t, 1, r.settle(t))

	r.clk.Advance(time.Minute)
	r.Reset(0)
	require.Zero(t, r.settle(t))
	r.engine.seen = nil
	near, m2 := r.frame(t, 2, a)
	near.Written = r.clk.Now().Add(telemetry.LeaseTTL - 1)
	late, m3 := r.frame(t, 3, a)
	late.Written = r.clk.Now().Add(telemetry.LeaseTTL)
	r.handle(t, first, near, late)
	r.clk.Advance(time.Minute)
	require.Zero(t, r.settle(t))
	require.ElementsMatch(t, []string{mids[0], mids[1], m2[0], m3[0]}, r.engine.order())
	for _, in := range r.engine.seen {
		require.Equal(t, in.Envelope.MID != m3[0], in.Redelivered)
	}
}

// 依赖故障时整批等待并从中断处继续，不计次数，已完成的记录不重复求值，已失败的记录不重复入队。
func TestFramesWaitForDependency(t *testing.T) {
	r := newFrameRig()
	ctx := t.Context()
	a, b := idgen.New(), idgen.New()
	fr, mids := r.frame(t, 1, a, a, a, b, b)
	// 乙的单条失败得出结论之后，甲才遇到依赖故障。
	concluded := make(chan struct{})
	var once sync.Once
	r.Healthy = func(context.Context) error {
		once.Do(func() { close(concluded) })
		return r.sick
	}
	r.engine.outcome[mids[1]], r.engine.outcome[mids[3]] = func() error { <-concluded; return outside() }, times(1)
	frames := []telemetry.Frame{fr}
	for range 2 {
		_, err := r.Handle(ctx, 0, frames)
		require.True(t, errorx.IsCode(err, errorx.CodeUnavailable))
	}
	// 原因不明的错误在共享依赖也不可用时按依赖故障处理。
	r.engine.outcome[mids[1]], r.sick = single, errors.New("数据库不可用")
	_, err := r.Handle(ctx, 0, frames)
	require.Error(t, err)
	delete(r.engine.outcome, mids[1])
	r.sick = nil
	r.handle(t, frames...)
	count := func(mid string) (n int) {
		for _, v := range r.engine.order() {
			if v == mid {
				n++
			}
		}
		return n
	}
	require.Equal(t, []int{1, 4, 1, 1, 0},
		[]int{count(mids[0]), count(mids[1]), count(mids[2]), count(mids[3]), count(mids[4])})
	r.clk.Advance(time.Second)
	require.Zero(t, r.settle(t))
	require.Equal(t, []int{2, 1}, []int{count(mids[3]), count(mids[4])})

	r.full = true
	_, err = r.Handle(ctx, 0, frames)
	require.Error(t, err)
	_, err = r.Retry(ctx, &telemetry.Retry{})
	require.Error(t, err)
	r.full = false
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = r.Handle(canceled, 0, frames)
	require.ErrorIs(t, err, context.Canceled)
}

// 重试时遇到依赖故障，队列与次数都保留，恢复后仍有剩余的尝试机会。
func TestFramesSettleOutage(t *testing.T) {
	r := newFrameRig()
	ctx := t.Context()
	a := idgen.New()
	fr, mids := r.frame(t, 1, a, a)
	var fault error
	r.engine.outcome[mids[0]] = func() error { return cmp.Or(fault, single()) }
	r.handle(t, fr)
	fault = outside()
	for range 2 * frameAttempts {
		r.clk.Advance(time.Minute)
		_, err := r.Settle(ctx, 0)
		require.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "%v", err)
	}
	r.full, fault = true, nil
	_, err := r.Settle(ctx, 0)
	require.Error(t, err, "归档预留区已满时不重试")
	r.full = false
	calls := len(r.engine.order())
	for range frameAttempts - 2 {
		require.EqualValues(t, 1, r.settle(t))
		r.clk.Advance(time.Minute)
	}
	require.Empty(t, r.dead.sent)

	// 死信或缺口没有写成功时，记录仍留在队列中。
	r.dead.fail = errors.New("死信不可用")
	_, err = r.Settle(ctx, 0)
	require.Error(t, err)
	r.dead.fail, r.journal.fail = nil, errors.New("数据库不可用")
	_, err = r.Settle(ctx, 0)
	require.Error(t, err)
	r.journal.fail = nil
	require.Zero(t, r.settle(t))
	require.Equal(t, deadRecord{1, 0, 0, frameAttempts, mq.DLQReasonMaxDeliver}, r.dead.sent[len(r.dead.sent)-1])
	require.Equal(t, []gapRecord{{1, 1, observe.GapDeadLetter, a.String()}}, r.journal.gaps)
	require.Len(t, r.engine.order(), calls+frameAttempts-2+3+1, "次数只计单条失败")
	require.Equal(t, mids[1], r.engine.order()[len(r.engine.order())-1])
}

// 排在后面的记录首次求值遇到依赖故障时结果不明，下一次要先核对是否已经提交。
func TestFramesSettleUncertain(t *testing.T) {
	r := newFrameRig()
	a := idgen.New()
	fr, mids := r.frame(t, 1, a, a)
	r.engine.outcome[mids[0]] = times(1)
	r.engine.outcome[mids[1]] = outside
	r.handle(t, fr)
	r.clk.Advance(time.Second)
	_, err := r.Settle(t.Context(), 0)
	require.Error(t, err)
	delete(r.engine.outcome, mids[1])
	require.Zero(t, r.settle(t))
	require.Equal(t, []string{mids[0], mids[0], mids[1], mids[1]}, r.engine.order())
	require.False(t, r.engine.seen[2].Redelivered)
	require.True(t, r.engine.seen[3].Redelivered)
}

// 一台设备持续失败时，另一台设备的单次失败仍能及时重试，位置也不会长期停住。
// 每 100 ms 上报一次，持续失败的设备每条都有死信和缺口。
func TestFramesFailingDevice(t *testing.T) {
	r := newFrameRig()
	bad, good := idgen.New(), idgen.New()
	r.engine.device[bad] = single
	const total, flaky = 600, 300
	var worst uint64
	var retried string
	for seq := uint64(1); seq <= total; seq++ {
		fr, mids := r.frame(t, seq, bad, good)
		if seq == flaky {
			retried = mids[1]
			r.engine.outcome[retried] = times(1)
		}
		r.handle(t, fr)
		if held := r.settle(t); held > 0 {
			worst = max(worst, seq-held)
		}
		if seq == flaky+10 {
			require.Zero(t, r.settle(t), "一秒之内有结论")
			require.Equal(t, 2, len(slices.DeleteFunc(r.engine.order(), func(v string) bool { return v != retried })))
		}
		r.clk.Advance(100 * time.Millisecond)
	}
	require.LessOrEqual(t, worst, uint64(151), "只在首次用尽次数之前停住，至多 15 秒")
	require.Greater(t, worst, uint64(70))
	require.Zero(t, r.settle(t))
	require.Len(t, r.dead.sent, total)
	require.Len(t, r.journal.gaps, total)
	for i, v := range r.dead.sent {
		want := 1
		if i == 0 {
			want = frameAttempts
		}
		require.Equal(t, deadRecord{uint64(i + 1), 0, 0, want, mq.DLQReasonMaxDeliver}, v)
		require.Equal(t, gapRecord{v.frame, v.frame, observe.GapDeadLetter, bad.String()}, r.journal.gaps[i])
	}

	// 有一条成功后恢复正常的重试次数。
	delete(r.engine.device, bad)
	fr, _ := r.frame(t, total+1, bad)
	r.handle(t, fr)
	next, mids := r.frame(t, total+2, bad)
	r.engine.outcome[mids[0]] = times(1)
	r.handle(t, next)
	require.EqualValues(t, total+2, r.settle(t))
	r.clk.Advance(time.Second)
	require.Zero(t, r.settle(t))
	require.Len(t, r.dead.sent, total)
}

// 坏数据不能说明设备已经恢复，之后的失败仍然只尝试一次。
func TestFramesFailingAcrossPoison(t *testing.T) {
	r := newFrameRig()
	a := idgen.New()
	fr, mids := r.frame(t, 1, a, a, a)
	r.engine.device[a] = single
	r.engine.outcome[mids[1]] = func() error { return ruleengine.ErrInvalid }
	r.handle(t, fr)
	for range frameAttempts {
		r.clk.Advance(time.Minute)
		r.settle(t)
	}
	require.Equal(t, []deadRecord{
		{1, 0, 0, frameAttempts, mq.DLQReasonMaxDeliver},
		{1, 1, 0, 1, mq.DLQReasonPermanent},
		{1, 2, 0, 1, mq.DLQReasonMaxDeliver},
	}, r.dead.sent)
	require.Zero(t, r.settle(t))
}

// 时好时坏的设备不能让位置一直落后。只按条计次时，每条坏记录都要等满退避，成功一条又重新计次，积压只增不减。
func TestFramesFlakyDevice(t *testing.T) {
	for name, c := range map[string]struct {
		interval, span time.Duration
		bad            func(seq uint64) bool
	}{
		"每秒一条，一成失败":  {time.Second, 20 * time.Minute, func(seq uint64) bool { return seq%10 == 0 }},
		"每秒十条，一半失败":  {100 * time.Millisecond, 3 * time.Minute, func(seq uint64) bool { return seq%2 == 0 }},
		"每秒十条，每百条一次": {100 * time.Millisecond, 3 * time.Minute, func(seq uint64) bool { return seq%100 == 0 }},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFrameRig()
			flaky, good := idgen.New(), idgen.New()
			total := uint64(c.span / c.interval)
			var worst time.Duration
			failed := 0
			for seq := uint64(1); seq <= total; seq++ {
				fr, mids := r.frame(t, seq, flaky, good)
				if c.bad(seq) {
					r.engine.outcome[mids[0]] = single
					failed++
				}
				r.handle(t, fr)
				if held := r.settle(t); held > 0 {
					worst = max(worst, time.Duration(seq-held)*c.interval)
				}
				r.clk.Advance(c.interval)
			}
			for r.settle(t) > 0 {
				r.clk.Advance(time.Second)
			}
			require.LessOrEqual(t, worst, 2*queueBudget, "落后不随时间增长")
			require.Len(t, r.dead.sent, failed, "只有失败的记录进入死信")
			require.Len(t, r.journal.gaps, failed)
			order := slices.Compact(r.engine.order())
			require.Len(t, slices.Compact(slices.Sorted(slices.Values(order))), int(2*total), "其余记录都已求值")
		})
	}
}

// 高频上报的设备失败几次后恢复，积压在同一轮内清空，位置立即追上。
func TestFramesCatchUp(t *testing.T) {
	r := newFrameRig()
	a := idgen.New()
	var fault error
	r.engine.device[a] = func() error { return fault }
	var want []string
	fault = single()
	seq := uint64(0)
	for r.clk.Since(now()) < 5*time.Second {
		seq++
		fr, mids := r.frame(t, seq, a)
		want = append(want, mids...)
		r.handle(t, fr)
		require.EqualValues(t, 1, r.settle(t))
		r.clk.Advance(100 * time.Millisecond)
	}
	fault = nil
	r.engine.seen = nil
	r.clk.Advance(8 * time.Second)
	require.Zero(t, r.settle(t))
	require.Equal(t, want, r.engine.order())
	require.Empty(t, r.dead.sent)
}

// 积压很多时分轮处理，不让同分区的新上报一直等待。剩余的部分不再等退避时间。
func TestFramesSettleYields(t *testing.T) {
	r := newFrameRig()
	a := idgen.New()
	fr, mids := r.frame(t, 1, slices.Repeat([]uuid.UUID{a}, 6)...)
	r.engine.outcome[mids[0]] = times(1)
	r.handle(t, fr)
	r.clk.Advance(time.Second)
	r.engine.device[a] = func() error { r.clk.Advance(400 * time.Millisecond); return nil }
	r.engine.seen = nil
	require.EqualValues(t, 1, r.settle(t))
	require.Equal(t, mids[:4], r.engine.order())
	require.Zero(t, r.settle(t))
	require.Equal(t, mids, r.engine.order())
}

// 保留的记录达到上限时不再接收新的帧，先处理到期的记录。腾出空间后继续，同一批不会处理两次。
func TestFramesBackpressure(t *testing.T) {
	a, b := idgen.New(), idgen.New()
	for name, fill := range map[string]func(r *frameRig) telemetry.Frame{
		"条数": func(r *frameRig) telemetry.Frame {
			fr, _ := r.frame(t, 1, a)
			fr.Records = slices.Repeat(fr.Records, heldRecords)
			return fr
		},
		"字节": func(r *frameRig) telemetry.Frame {
			fr, _ := r.frame(t, 1, a, a)
			// 未知字段不影响识别设备。
			event := protowire.AppendTag(fr.Records[1].Event, 1000, protowire.BytesType)
			fr.Records[1].Event = protowire.AppendBytes(event, make([]byte, heldBytes))
			return fr
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFrameRig()
			full := fill(r)
			var fault error
			r.engine.device[a] = func() error { return fault }
			fault = single()
			r.handle(t, full)
			require.Len(t, r.engine.order(), 1)
			next, mids := r.frame(t, 2, b)
			for range 2 {
				_, err := r.Handle(t.Context(), 0, []telemetry.Frame{next})
				require.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "%v", err)
			}
			require.Len(t, r.engine.order(), 1, "没有到期时只等待")
			fault = outside()
			r.clk.Advance(time.Second)
			_, err := r.Handle(t.Context(), 0, []telemetry.Frame{next})
			require.Error(t, err)
			fault = nil
			r.handle(t, next)
			require.Len(t, r.engine.order(), 2+len(full.Records)+1)
			require.Equal(t, mids[0], r.engine.order()[len(r.engine.order())-1])
			require.Zero(t, r.settle(t))
		})
	}
}

// 记住的失败设备达到上限后，其余设备仍按正常次数重试。
func TestFramesFailingLimit(t *testing.T) {
	part := &framePartition{failing: make(map[uuid.UUID]struct{})}
	for range failingDevices + 1 {
		part.mark(uuid.New(), true)
	}
	require.Len(t, part.failing, failingDevices)
	id := uuid.New()
	for known := range part.failing {
		part.mark(known, false)
		break
	}
	part.mark(id, true)
	require.Contains(t, part.failing, id)
}

// 不同分区并发处理与重试，互不影响。
func TestFramesPartitions(t *testing.T) {
	r := newFrameRig()
	r.Ingress.Partitions = 4
	device := func(p int) uuid.UUID {
		for {
			if id := idgen.New(); mq.Partition(id, 4) == p {
				return id
			}
		}
	}
	frames := make([][]telemetry.Frame, 4)
	for p := range frames {
		devices := []uuid.UUID{device(p), device(p)}
		for i := range 20 {
			fr, mids := r.frame(t, uint64(i+1), devices...)
			for k := range fr.Records {
				var ev eventv1.DeviceEvent
				require.NoError(t, proto.Unmarshal(fr.Records[k].Event, &ev))
				ev.GetProperty().SourcePartition = new(uint32(4 + p))
				body, err := proto.Marshal(&ev)
				require.NoError(t, err)
				fr.Records[k].Event = body
			}
			r.engine.outcome[mids[i%2]] = times(1)
			frames[p] = append(frames[p], fr)
		}
	}
	var g sync.WaitGroup
	for p, list := range frames {
		g.Go(func() {
			for i := range list {
				_, err := r.Handle(t.Context(), p, list[i:i+1])
				assert.NoError(t, err)
				_, err = r.Settle(t.Context(), p)
				assert.NoError(t, err)
				r.clk.Advance(time.Second)
			}
			assert.Eventually(t, func() bool {
				r.clk.Advance(time.Minute)
				held, err := r.Settle(t.Context(), p)
				return err == nil && held == 0
			}, 10*time.Second, time.Millisecond)
		})
	}
	g.Wait()
	require.Empty(t, r.dead.sent)
	require.Len(t, r.engine.seen, 4*(40+20))
}

// 坏数据不重试：先写死信，再登记缺口，然后才处理同设备的后续记录。
func TestFramesPoison(t *testing.T) {
	r := newFrameRig()
	ctx := t.Context()
	a := idgen.New()
	fr, mids := r.frame(t, 7, a, a, a)
	r.engine.outcome[mids[0]] = func() error { return ruleengine.ErrInvalid }
	r.engine.outcome[mids[2]] = func() error { panic("求值异常") }
	r.engine.outcome[mids[1]] = func() error {
		r.journal.mu.Lock()
		defer r.journal.mu.Unlock()
		if len(r.journal.gaps) != 1 {
			return outside()
		}
		return nil
	}
	r.handle(t, fr)
	require.EqualValues(t, 7, r.settle(t), "panic 只影响这一条，不能使进程反复退出")
	broken := telemetry.Frame{Sequence: 8, TelemetryFrame: &eventv1.TelemetryFrame{
		Records: []*eventv1.TelemetryRecord{{Event: []byte{0xff}, Sequence: 1}},
	}}
	r.handle(t, broken)
	require.Equal(t, []deadRecord{{7, 0, 0, 1, mq.DLQReasonPermanent}, {8, 0, 0, 1, mq.DLQReasonPermanent}}, r.dead.sent)
	require.Equal(t, []gapRecord{
		{7, 7, observe.GapDeadLetter, a.String()}, {8, 8, observe.GapDeadLetter, ""},
	}, r.journal.gaps, "认不出设备的坏数据按整个分区登记")

	r = newFrameRig()
	fr, mids = r.frame(t, 1, a)
	r.engine.outcome[mids[0]] = func() error { return ruleengine.ErrInvalid }
	r.dead.fail = errors.New("死信不可用")
	_, err := r.Handle(ctx, 0, []telemetry.Frame{fr})
	require.Error(t, err)
	require.Empty(t, r.journal.gaps)
	r.dead.fail, r.journal.fail = nil, errors.New("数据库不可用")
	_, err = r.Handle(ctx, 0, []telemetry.Frame{fr})
	require.Error(t, err, "缺口登记失败时不能推进")
}

// 隔离结论、坏帧和丢失都在处理后续记录之前登记缺口，同一批重试时不重复登记。
func TestFramesIsolation(t *testing.T) {
	r := newFrameRig()
	ctx := t.Context()
	a := idgen.New()
	outcome := func(c eventv1.TelemetryOutcome_Conclusion) telemetry.Frame {
		return telemetry.Frame{TelemetryFrame: &eventv1.TelemetryFrame{
			Outcomes: []*eventv1.TelemetryOutcome{{Conclusion: c}},
		}}
	}
	last, mids := r.frame(t, 5, a)
	frames := []telemetry.Frame{
		outcome(eventv1.TelemetryOutcome_CONCLUSION_ISOLATED),
		{Corrupt: true},
		outcome(eventv1.TelemetryOutcome_CONCLUSION_FRAME_ISOLATED),
		outcome(eventv1.TelemetryOutcome_CONCLUSION_REJECTED),
		last,
	}
	for i := range frames {
		frames[i].Sequence = uint64(i + 1)
	}
	r.engine.outcome[mids[0]] = func() error {
		r.journal.mu.Lock()
		defer r.journal.mu.Unlock()
		if len(r.journal.gaps) != 3 {
			return nil
		}
		return outside()
	}
	for range 2 {
		_, err := r.Handle(ctx, 0, frames)
		require.Error(t, err)
	}
	require.Equal(t, []gapRecord{
		{1, 1, observe.GapIsolated, ""}, {2, 2, observe.GapFrameCorrupt, ""}, {3, 3, observe.GapIsolated, ""},
	}, r.journal.gaps)
	require.NoError(t, r.Lost(ctx, 0, 6, 9))
	require.Equal(t, gapRecord{6, 9, observe.GapFrameLost, ""}, r.journal.gaps[3])
	require.Len(t, r.journal.gaps, 4)
}

// 处理器隔离的结论带有设备时只登记这些设备，有一条认不出就按整个分区登记。
func TestFramesIsolatedOwners(t *testing.T) {
	r := newFrameRig()
	r.Ingress.Partitions = 8
	tenant, a, b := idgen.New().String(), idgen.New(), idgen.New()
	for mq.Partition(b, 8) != mq.Partition(a, 8) {
		b = idgen.New()
	}
	other := idgen.New()
	for mq.Partition(other, 8) == mq.Partition(a, 8) {
		other = idgen.New()
	}
	item := func(c eventv1.TelemetryOutcome_Conclusion, tenant, device string) *eventv1.TelemetryOutcome {
		return &eventv1.TelemetryOutcome{Conclusion: c, TenantId: tenant, DeviceId: device}
	}
	isolated := eventv1.TelemetryOutcome_CONCLUSION_ISOLATED
	known, rejected := item(isolated, tenant, a.String()), eventv1.TelemetryOutcome_CONCLUSION_REJECTED
	for i, tc := range []struct {
		outcomes []*eventv1.TelemetryOutcome
		want     string
	}{
		{[]*eventv1.TelemetryOutcome{known, item(rejected, tenant, other.String())}, a.String()},
		{[]*eventv1.TelemetryOutcome{known, item(isolated, tenant, b.String())}, a.String() + "," + b.String()},
		{[]*eventv1.TelemetryOutcome{known, item(isolated, "", "")}, ""},
		{[]*eventv1.TelemetryOutcome{known, item(isolated, tenant, other.String())}, ""},
		{[]*eventv1.TelemetryOutcome{item(isolated, "", a.String())}, ""},
	} {
		fr := telemetry.Frame{Sequence: uint64(i + 1), TelemetryFrame: &eventv1.TelemetryFrame{Outcomes: tc.outcomes}}
		_, err := r.Handle(t.Context(), mq.Partition(a, 8), []telemetry.Frame{fr})
		require.NoError(t, err)
		require.Equal(t, gapRecord{fr.Sequence, fr.Sequence, observe.GapIsolated, tc.want}, r.journal.gaps[i])
	}
}

// 死信重放直接求值。原记录早有结论，重放的结果不影响同设备正在排队的记录，也不再登记缺口。
func TestFramesReplay(t *testing.T) {
	r := newFrameRig()
	ctx := t.Context()
	a := idgen.New()
	fr, live := r.frame(t, 4, a, a)
	r.engine.outcome[live[1]] = times(1)
	r.handle(t, fr)
	require.EqualValues(t, 4, r.settle(t))

	rec, mid := r.record(t, a)
	retry := &telemetry.Retry{
		Record: telemetry.Record{Reader: telemetry.ReaderRule, Frame: 4}, Replay: 2,
		Items: []*eventv1.TelemetryRetryItem{{Index: 3, Record: rec}},
	}
	replay := func(fn func() error) []int {
		t.Helper()
		r.engine.outcome[mid] = fn
		failed, err := r.Retry(t.Context(), retry)
		require.NoError(t, err)
		require.EqualValues(t, 4, r.settle(t), "未决的记录仍在等待")
		return failed
	}
	require.Empty(t, replay(nil))
	require.NoError(t, r.Replayed(ctx, retry))
	require.EqualValues(t, 4, r.settle(t))
	require.True(t, r.engine.seen[2].Redelivered)
	require.Equal(t, []int{0}, replay(single), "由重放任务写回死信")
	require.Empty(t, r.dead.sent)
	require.Empty(t, replay(func() error { return ruleengine.ErrBudget }))
	require.Equal(t, []deadRecord{{4, 3, 2, 1, mq.DLQReasonPermanent}}, r.dead.sent)
	require.Empty(t, r.journal.gaps, "原记录进入死信时已登记")
	r.engine.outcome[mid] = outside
	_, err := r.Retry(ctx, retry)
	require.Error(t, err)

	r.clk.Advance(time.Second)
	require.Zero(t, r.settle(t))
	require.Equal(t, live[1], r.engine.order()[len(r.engine.order())-1])
}

// 遥测日志的属性须来自原始日志的来源分区，两条链路不能互相冒充。
func TestDeviceStream(t *testing.T) {
	s := &Ingress{Partitions: 8}
	report := func(partition *uint32) *eventv1.DeviceEvent {
		return &eventv1.DeviceEvent{Payload: &eventv1.DeviceEvent_Property{
			Property: &eventv1.PropertyReport{SourcePartition: partition},
		}}
	}
	event := &eventv1.DeviceEvent{Payload: &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{}}}
	for _, tc := range []struct {
		stream string
		event  *eventv1.DeviceEvent
		ok     bool
	}{
		{"", event, true},
		{"EVENTS_3", report(new(uint32(3))), true},
		{"EVENTS_4", event, false},
		{"TELEMETRY_3", event, true},
		{"TELEMETRY_3", report(new(uint32(11))), true},
		{"TELEMETRY_3", report(new(uint32(3))), false},
		{"TELEMETRY_3", report(nil), false},
		{"TELEMETRY_4", event, false},
		{"TELEMETRY_RAW_3", event, false},
	} {
		require.Equal(t, tc.ok, s.validStream(tc.event, tc.stream, 3), tc.stream)
	}
}

type frameStore struct {
	registered       chan bool
	inspected, swept atomic.Int64
	down             atomic.Bool
}

func (s *frameStore) result() error {
	if s.down.Load() {
		return errors.New("暂不可用")
	}
	return nil
}

func (s *frameStore) RegisterLog(context.Context) (bool, error) {
	select {
	case done := <-s.registered:
		return done, nil
	default:
		return false, s.result()
	}
}

func (s *frameStore) InspectLog(context.Context, int) error {
	s.inspected.Add(1)
	return s.result()
}

func (s *frameStore) SweepLog(context.Context) error {
	s.swept.Add(1)
	return s.result()
}

type frameReader struct {
	ready   chan struct{}
	running chan struct{}
}

func (r *frameReader) Ready() <-chan struct{} { return r.ready }
func (r *frameReader) Run(ctx context.Context) error {
	close(r.running)
	<-ctx.Done()
	return nil
}

// 登记之前不影响就绪，登记之后读者没有认领成功时就绪检查失败。
func TestFrameLogLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &frameStore{registered: make(chan bool, 1)}
		store.down.Store(true)
		reader := &frameReader{ready: make(chan struct{}), running: make(chan struct{})}
		l := &FrameLog{
			Store: store, Reader: reader, Partitions: 2, Clock: clock.Real(),
			Logger: slog.New(slog.DiscardHandler),
		}
		require.Equal(t, "rule-telemetry", l.Name())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- l.Run(ctx) }()
		time.Sleep(12 * time.Second)
		synctest.Wait()
		require.NoError(t, l.Check(ctx))
		require.Zero(t, store.inspected.Load())
		store.registered <- true
		<-reader.running
		synctest.Wait()
		require.Error(t, l.Check(ctx))
		close(reader.ready)
		require.NoError(t, l.Check(ctx))
		require.EqualValues(t, 2, store.inspected.Load())
		store.down.Store(false)
		time.Sleep(61 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 4, store.inspected.Load(), "每分钟核对一次")
		require.EqualValues(t, 2, store.swept.Load())
		cancel()
		require.NoError(t, <-done)

		// 一直没有登记时正常退出。
		idle := &FrameLog{Store: &frameStore{}, Clock: clock.Real(), Logger: slog.New(slog.DiscardHandler)}
		ctx, cancel = context.WithCancel(t.Context())
		go func() { done <- idle.Run(ctx) }()
		synctest.Wait()
		cancel()
		require.NoError(t, <-done)
	})
}

// 旧副本退出之前反复尝试归档，完成后不再调用，组件运行到服务退出。
func TestLogRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		l := &LogRetirement{
			Clock: clock.Real(), Logger: slog.New(slog.DiscardHandler),
			Retire: func(context.Context) (bool, error) {
				calls++
				if calls < 3 {
					return false, errors.New("旧副本仍在运行")
				}
				return true, nil
			},
		}
		require.Equal(t, "rule-telemetry-retirement", l.Name())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- l.Run(ctx) }()
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, 3, calls)
		require.Empty(t, done)
		cancel()
		require.NoError(t, <-done)
	})
}

type claimSource struct {
	telemetry.Journal
	claim *telemetry.Claim
	steps *[]string
}

func (c claimSource) Claim(context.Context, string, int, uuid.UUID) (*telemetry.Claim, error) {
	return c.claim, nil
}

func (c claimSource) Release(context.Context, *telemetry.Claim) error {
	*c.steps = append(*c.steps, "让出")
	return nil
}

func TestClaimJournal(t *testing.T) {
	var steps []string
	reset := func(p int) { steps = append(steps, "清除 "+strconv.Itoa(p)) }
	j := ClaimJournal{Journal: claimSource{}, Reset: reset}
	_, err := j.Claim(t.Context(), telemetry.ReaderRule, 1, uuid.Nil)
	require.NoError(t, err)
	require.Empty(t, steps, "没有认领到时不清除状态")
	j.Journal = claimSource{claim: &telemetry.Claim{}, steps: &steps}
	_, err = j.Claim(t.Context(), telemetry.ReaderRule, 2, uuid.Nil)
	require.NoError(t, err)
	require.NoError(t, j.Release(t.Context(), &telemetry.Claim{Partition: 2}))
	require.Equal(t, []string{"清除 2", "清除 2", "让出"}, steps)
}

func TestIntakeFull(t *testing.T) {
	m := &Intake{Clock: clock.NewFake(now()), Capacity: func(context.Context) error { return nil }}
	specs := (&Ingress{Intake: m, Partitions: 1}).Specs()
	for i := range specs {
		m.Bind(specs[i], &fakePull{})
	}
	require.True(t, m.Full("rule-eval"), "首次容量检查之前不接收新输入")
	m.update(t.Context())
	require.False(t, m.Full("rule-eval"))
}
