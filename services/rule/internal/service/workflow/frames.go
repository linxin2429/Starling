package workflow

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

const (
	// frameWorkers 与 partitionWorkers 限制本副本和单个分区同时求值的设备数，避免占满数据库连接。
	frameWorkers     = 16
	partitionWorkers = 8
	recordBudget     = 10 * time.Second

	// frameAttempts 是一条记录的尝试次数，与 rule-eval 在 EVENTS 上的投递上限相同。次数只在内存中累计，
	// 使进程直接退出的记录由接管者重新计次。
	frameAttempts = deliveryBudget
	// queueBudget 是一台设备从开始排队到清空，退避时间合计的上限，约为一条记录用尽次数所需的时间。
	// 超过后每条只尝试一次。只按条计次时，时好时坏的设备每条坏记录都要等满退避，积压只增不减，
	// 位置一直落后，整个分区的窗口都不能结算。依赖故障的时间不计入。
	queueBudget = 15 * time.Second
	// heldRecords 与 heldBytes 限制一个分区保留在内存中的记录，达到后不再接收新的帧。
	heldRecords = 4096
	heldBytes   = 16 << 20
	// settleBudget 限制一台设备连续处理积压的时间，超过后先让出，避免同分区的新上报一直等它。
	settleBudget = time.Second
	// failingDevices 限制记住的持续失败的设备数。超出的设备仍按正常次数重试。
	failingDevices = 16384
)

// FrameJournal 登记遥测日志的缺口。
type FrameJournal interface {
	// LoseFrames 登记没有得出结论的帧，跨越它的窗口重新计时。owners 为空表示认不出设备，影响整个分区。
	LoseFrames(ctx context.Context, partition int, from, to uint64, reason observe.GapReason,
		owners []wf.SourceOwner) error
}

// DeadLetters 把不再处理的记录写入死信。
type DeadLetters interface {
	DeadLetter(ctx context.Context, reader string, partition int, frame uint64, item *eventv1.TelemetryRetryItem,
		replay, delivered int, reason string) error
}

// FrameOptions 是遥测日志读者的依赖。
type FrameOptions struct {
	Ingress *Ingress
	Journal FrameJournal
	Dead    DeadLetters
	// Full 表示归档预留区已满，此时不接收新输入。
	Full func() bool
	// Healthy 探测共享依赖。只有它也失败时，原因不明的错误才算依赖故障。
	Healthy func(context.Context) error
	Clock   clock.Clock
	Metrics *observe.Metrics
	Logger  *slog.Logger
}

// Frames 是遥测日志的规则读者。同一设备的记录严格按日志次序求值，不同设备并行。
//
// 单条失败时，它和同设备之后的记录留在分区的内存队列中，已提交的位置停在最早一条之前。
// 队列不落库：退出或分区被接管后，接管者从已提交的位置重读，得到同样的次序。
type Frames struct {
	FrameOptions
	slots chan struct{}
	mu    sync.Mutex
	parts map[int]*framePartition // 由 mu 保护，取出后只由该分区的处理协程访问
}

var (
	_ telemetry.Handler      = (*Frames)(nil)
	_ telemetry.Holder       = (*Frames)(nil)
	_ telemetry.RetryHandler = (*Frames)(nil)
)

// framePartition 是一次认领期间的内存状态。
type framePartition struct {
	since   time.Time   // 认领时刻
	marked  uint64      // 已核对隔离结论的帧
	batch   *frameBatch // 因依赖故障中断的批次，重试时从中断处继续
	queues  map[uuid.UUID]*frameQueue
	failing map[uuid.UUID]struct{} // 用尽过次数、之后还没有成功过，且没有排队的设备
}

type frameBatch struct {
	first, last uint64
	lanes       []*frameLane
}

// frameLane 是一批中同一设备的全部记录。next 之前的都有结论，处理结束后其余的进入队列。
type frameLane struct {
	device  uuid.UUID
	items   []frameRecord
	next    int
	waiting bool // 同设备有更早的记录没有结论
	failing bool
}

// frameQueue 是一台设备保留的记录，按日志次序排列。首项有结论之后才处理下一项。
type frameQueue struct {
	device   uuid.UUID
	items    []frameRecord
	attempts int           // 首项已尝试的次数
	due      time.Time     // 首项下次尝试的时刻
	waited   time.Duration // 开始排队以来的退避合计
	failing  bool
}

type frameRecord struct {
	partition   int
	frame       uint64
	replay      int
	redelivered bool
	attempts    int  // 包含本次的尝试次数
	last        bool // 再失败就不再重试
	item        *eventv1.TelemetryRetryItem
}

// NewFrames 创建读者。
func NewFrames(opts FrameOptions) *Frames {
	return &Frames{
		FrameOptions: opts, slots: make(chan struct{}, frameWorkers), parts: make(map[int]*framePartition),
	}
}

// Reset 清除一个分区的内存状态，在认领和让出时调用。之后从已提交的位置重读，保留旧队列会重复求值。
func (f *Frames) Reset(partition int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.parts, partition)
}

func (f *Frames) partition(p int) *framePartition {
	f.mu.Lock()
	defer f.mu.Unlock()
	part := f.parts[p]
	if part == nil {
		part = &framePartition{
			since: f.Clock.Now(), queues: make(map[uuid.UUID]*frameQueue), failing: make(map[uuid.UUID]struct{}),
		}
		f.parts[p] = part
	}
	return part
}

func errArchiveFull() error {
	return errorx.Unavailable(errorx.ReasonUnavailable, "归档预留区已满，暂停接收遥测日志")
}

// Handle 处理连续的若干帧。单条失败的记录进入队列，由 Settle 重试，因此不返回失败。
func (f *Frames) Handle(ctx context.Context, p int, frames []telemetry.Frame) ([][]telemetry.Failure, error) {
	if f.Full() {
		return nil, errArchiveFull()
	}
	part := f.partition(p)
	// 中断的批次须先处理完，它的记录已计入接收，不受上限影响。
	if part.batch == nil && part.crowded() {
		if _, err := f.Settle(ctx, p); err != nil {
			return nil, err
		}
		if part.crowded() {
			return nil, errorx.Unavailable(errorx.ReasonUnavailable, "等待重试的遥测记录已达上限，暂停接收")
		}
	}
	if err := f.isolate(ctx, p, part, frames); err != nil {
		return nil, err
	}
	batch := part.resume(p, frames)
	group, inner := errgroup.WithContext(ctx)
	group.SetLimit(partitionWorkers)
	for _, lane := range batch.lanes {
		if !lane.waiting && lane.next < len(lane.items) {
			group.Go(func() error { return f.evaluate(inner, lane) })
		}
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	part.finish(f.Clock.Now())
	return make([][]telemetry.Failure, len(frames)), nil
}

// Settle 重试到期的记录，返回仍保留的最早一帧。
func (f *Frames) Settle(ctx context.Context, p int) (uint64, error) {
	part := f.partition(p)
	now := f.Clock.Now()
	var due []*frameQueue
	for _, q := range part.queues {
		if !now.Before(q.due) {
			due = append(due, q)
		}
	}
	if len(due) > 0 {
		if f.Full() {
			return 0, errArchiveFull()
		}
		group, inner := errgroup.WithContext(ctx)
		group.SetLimit(partitionWorkers)
		for _, q := range due {
			group.Go(func() error { return f.drain(inner, q) })
		}
		err := group.Wait()
		for _, q := range due {
			if len(q.items) == 0 {
				delete(part.queues, q.device)
				part.mark(q.device, q.failing)
			}
		}
		if err != nil {
			return 0, err
		}
	}
	return part.held(), nil
}

// drain 从首项开始依次处理一台设备保留的记录，直到首项再次失败、全部有结论或用完本轮时间。
func (f *Frames) drain(ctx context.Context, q *frameQueue) error {
	release, err := f.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	for start := f.Clock.Now(); len(q.items) > 0 && f.Clock.Since(start) < settleBudget; {
		r := q.items[0]
		r.redelivered = r.redelivered || q.attempts > 0
		r.attempts = q.attempts + 1
		r.last = q.failing || r.attempts >= frameAttempts || q.waited >= queueBudget
		v, err := f.apply(ctx, r)
		if err != nil {
			// 结果不明，重试时先核对是否已经提交。
			q.items[0].redelivered = true
			return err
		}
		if v == verdictFailed {
			q.postpone(f.Clock.Now(), r.attempts)
			return nil
		}
		q.failing = v.failing(q.failing)
		q.items[0] = frameRecord{}
		q.items, q.attempts = q.items[1:], 0
	}
	return nil
}

// postpone 安排首项的下一次尝试。
func (q *frameQueue) postpone(now time.Time, attempts int) {
	delay := mq.DefaultBackoff().Delay(uint64(max(attempts, 0)))
	q.attempts, q.due = attempts, now.Add(delay)
	q.waited += delay
}

func (part *framePartition) held() uint64 {
	var first uint64
	for _, q := range part.queues {
		if n := q.items[0].frame; first == 0 || n < first {
			first = n
		}
	}
	return first
}

func (part *framePartition) crowded() bool {
	records, bytes := 0, 0
	for _, q := range part.queues {
		records += len(q.items)
		for i := range q.items {
			bytes += len(q.items[i].item.GetRecord().GetEvent())
		}
	}
	return records >= heldRecords || bytes >= heldBytes
}

func (part *framePartition) mark(device uuid.UUID, failing bool) {
	switch {
	case !failing:
		delete(part.failing, device)
	case len(part.failing) < failingDevices:
		part.failing[device] = struct{}{}
	}
}

// isolate 为处理器隔离或无法解码的帧登记缺口。它必须先于后续记录的求值，否则窗口会越过缺失的上报。
func (f *Frames) isolate(ctx context.Context, p int, part *framePartition, frames []telemetry.Frame) error {
	for i := range frames {
		fr := &frames[i]
		if fr.Sequence <= part.marked {
			continue
		}
		if reason, owners, lost := f.frameGap(p, fr); lost {
			if err := f.Journal.LoseFrames(ctx, p, fr.Sequence, fr.Sequence, reason, owners); err != nil {
				return err
			}
		}
		part.marked = fr.Sequence
	}
	return nil
}

// frameGap 返回一帧中没有参与判断的上报属于哪些设备。只要有一条认不出设备，就返回空，按整个分区登记。
func (f *Frames) frameGap(
	p int, fr *telemetry.Frame,
) (reason observe.GapReason, owners []wf.SourceOwner, lost bool) {
	if fr.Corrupt {
		return observe.GapFrameCorrupt, nil, true
	}
	located := true
	for _, o := range fr.GetOutcomes() {
		switch o.GetConclusion() {
		case eventv1.TelemetryOutcome_CONCLUSION_ISOLATED, eventv1.TelemetryOutcome_CONCLUSION_FRAME_ISOLATED:
		default:
			continue
		}
		lost = true
		if device, err := idgen.Parse(o.GetDeviceId()); err != nil || !wire.ID(o.GetTenantId()) ||
			mq.Partition(device, f.Ingress.Partitions) != p {
			located = false
			continue
		}
		owners = append(owners, wf.SourceOwner{TenantID: o.GetTenantId(), DeviceID: o.GetDeviceId()})
	}
	if !located {
		owners = nil
	}
	return observe.GapIsolated, owners, lost
}

// resume 返回本批的处理进度。依赖故障后会以相同的帧再次调用，已处理的记录不重复求值。
func (part *framePartition) resume(p int, frames []telemetry.Frame) *frameBatch {
	first, last := frames[0].Sequence, frames[len(frames)-1].Sequence
	if b := part.batch; b != nil && b.first == first && b.last == last {
		return b
	}
	b := &frameBatch{first: first, last: last}
	lanes := make(map[uuid.UUID]*frameLane)
	for i := range frames {
		fr := &frames[i]
		if fr.Corrupt {
			continue
		}
		// 上一个持有者可能处理过认领之前写入的帧，其中领先于已提交位置的部分会重读。余量吸收两端的时钟误差。
		again := fr.Written.Before(part.since.Add(telemetry.LeaseTTL))
		for k, r := range fr.GetRecords() {
			// 无法识别设备的记录归入同一组，求值时按坏数据处理。
			id, err := telemetry.ParseIdentity(r.GetEvent())
			if err != nil {
				id = telemetry.Identity{}
			}
			lane := lanes[id.DeviceID]
			if lane == nil {
				_, failing := part.failing[id.DeviceID]
				lane = &frameLane{device: id.DeviceID, waiting: part.queues[id.DeviceID] != nil, failing: failing}
				lanes[id.DeviceID] = lane
				b.lanes = append(b.lanes, lane)
			}
			lane.items = append(lane.items, frameRecord{
				partition: p, frame: fr.Sequence, redelivered: again,
				item: &eventv1.TelemetryRetryItem{Index: int32(k), Record: r},
			})
		}
	}
	part.batch = b
	return b
}

// evaluate 按次序处理一台设备的记录，遇到单条失败就停下。越过它继续会使“连续 N 次”等判断漏掉中间值。
func (f *Frames) evaluate(ctx context.Context, lane *frameLane) error {
	release, err := f.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	for ; lane.next < len(lane.items); lane.next++ {
		r := &lane.items[lane.next]
		r.attempts, r.last = 1, lane.failing
		v, err := f.apply(ctx, *r)
		if err != nil {
			// 结果不明，重试时先核对是否已经提交。
			r.redelivered = true
			return err
		}
		if v == verdictFailed {
			lane.waiting = true
			return nil
		}
		lane.failing = v.failing(lane.failing)
	}
	return nil
}

// finish 把没有结论的记录移入队列。各设备并行求值时不能改动队列，因此在全部结束后统一处理，
// 批次中断后重试也不会重复入队。
func (part *framePartition) finish(now time.Time) {
	for _, lane := range part.batch.lanes {
		rest := lane.items[lane.next:]
		q := part.queues[lane.device]
		if q == nil {
			part.mark(lane.device, lane.failing)
			if len(rest) == 0 {
				continue
			}
			q = &frameQueue{device: lane.device}
			q.postpone(now, 1)
			part.queues[lane.device] = q
		}
		q.items = append(q.items, rest...)
	}
	part.batch = nil
}

func (f *Frames) acquire(ctx context.Context) (release func(), err error) {
	select {
	case f.slots <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-f.slots
			return nil, err
		}
		return func() { <-f.slots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// verdict 是一次求值的结论。
type verdict int

const (
	verdictFailed    verdict = iota // 只有这一条失败，稍后重试
	verdictPassed                   // 求值成功
	verdictRefused                  // 坏数据，已写入死信并登记缺口
	verdictExhausted                // 不再重试，已写入死信并登记缺口
)

// failing 返回得出结论后设备是否仍在持续失败。用尽次数后，该设备的后续记录失败一次就不再重试，
// 否则每条都等满退避时间，积压只增不减，位置也一直停住。坏数据不能说明设备已经恢复。
func (v verdict) failing(before bool) bool {
	return v == verdictExhausted || before && v != verdictPassed
}

// apply 求值一条记录。返回错误表示共享依赖故障，这次尝试不计次数，须原地等待后重试。
func (f *Frames) apply(ctx context.Context, r frameRecord) (verdict, error) {
	err := f.observe(ctx, r)
	switch {
	case err == nil:
		return verdictPassed, nil
	case ctx.Err() != nil:
		return verdictFailed, ctx.Err()
	case mq.IsPermanent(err):
		return verdictRefused, f.discard(ctx, r, mq.DLQReasonPermanent)
	case f.outage(ctx, err):
		return verdictFailed, err
	case !r.last:
		f.Logger.WarnContext(ctx, "规则求值失败，稍后重试", "partition", r.partition, "frame", r.frame,
			"index", r.item.GetIndex(), "attempts", r.attempts, "panic", errors.Is(err, errFramePanic),
			"reason", errorx.ReasonOf(err))
		return verdictFailed, nil
	}
	if err := f.discard(ctx, r, mq.DLQReasonMaxDeliver); err != nil {
		return verdictFailed, err
	}
	if r.attempts >= frameAttempts {
		// 持续失败的设备只在首次用尽时记录，之后由指标和死信反映。
		f.Logger.ErrorContext(ctx, "规则记录重试用尽，已转入死信", "partition", r.partition, "frame", r.frame,
			"index", r.item.GetIndex(), "attempts", r.attempts, "panic", errors.Is(err, errFramePanic),
			"reason", errorx.ReasonOf(err))
	}
	return verdictExhausted, nil
}

// discard 先写死信，再登记缺口。两步都完成后记录才算有结论，中途退出时由接管者重新处理，死信编号固定，不会重复。
func (f *Frames) discard(ctx context.Context, r frameRecord, reason string) error {
	err := f.Dead.DeadLetter(ctx, telemetry.ReaderRule, r.partition, r.frame, r.item, r.replay, r.attempts, reason)
	if err != nil {
		return err
	}
	f.Metrics.Blocked(ctx, observe.SourceDeadLetter)
	if r.replay > 0 {
		// 原记录进入死信时已登记缺口。再次登记会推后界限，已经重新计时的窗口又要从头开始。
		return nil
	}
	var owners []wf.SourceOwner
	if msg, _, err := telemetry.Expand(r.partition, f.Ingress.Partitions, r.item.GetRecord()); err == nil {
		if o := f.Ingress.owner(msg, mq.PartitionStreamName(mq.StreamTelemetry, r.partition)); o.DeviceID != "" {
			owners = append(owners, o)
		}
	}
	return f.Journal.LoseFrames(ctx, r.partition, r.frame, r.frame, observe.GapDeadLetter, owners)
}

var errFramePanic = errors.New("规则求值发生 panic")

// observe 为一条记录建立自己的租户上下文后求值。panic 按单条失败处理，否则重启后仍从这一帧开始，会反复退出。
func (f *Frames) observe(ctx context.Context, r frameRecord) (err error) {
	defer func() {
		if recover() != nil {
			err = errFramePanic
		}
	}()
	msg, _, err := telemetry.Expand(r.partition, f.Ingress.Partitions, r.item.GetRecord())
	if err != nil {
		return mq.Permanent(err)
	}
	ctx, cancel := context.WithTimeout(mq.MessageContext(ctx, "rule", msg), recordBudget)
	defer cancel()
	return classified(f.Ingress.observe(ctx, msg, wf.SourcePosition{
		Stream: mq.PartitionStreamName(mq.StreamTelemetry, r.partition), First: r.frame, Sequence: r.frame,
	}, r.redelivered))
}

// outage 判断失败是否来自共享依赖。明确的不可用、超时和授权范围缺失直接算依赖故障。
// 内部错误可能只与这条记录有关，共享依赖探测正常时按单条失败处理，否则一条坏记录会停住整个分区。
func (f *Frames) outage(ctx context.Context, err error) bool {
	if !dependency(err) || errors.Is(err, errFramePanic) {
		return false
	}
	switch errorx.CodeOf(err) {
	case errorx.CodeInternal, errorx.CodeUnknown:
		return errorx.IsReason(err, scopeIncomplete) || f.Healthy(ctx) != nil
	default:
		return true
	}
}

// Lost 登记确认丢失的帧。
func (f *Frames) Lost(ctx context.Context, p int, from, to uint64) error {
	return f.Journal.LoseFrames(ctx, p, from, to, observe.GapFrameLost, nil)
}

// Retry 处理死信重放，返回仍然失败的下标，由调用方写回死信。原记录已有结论，不进入设备队列，也不影响读者位置。
func (f *Frames) Retry(ctx context.Context, r *telemetry.Retry) ([]int, error) {
	if f.Full() {
		return nil, errArchiveFull()
	}
	var failed []int
	for i, item := range r.Items {
		v, err := f.apply(ctx, frameRecord{
			partition: r.Partition, frame: r.Frame, replay: r.Replay, redelivered: true, attempts: 1, item: item,
		})
		if err != nil {
			return nil, err
		}
		if v == verdictFailed {
			failed = append(failed, i)
		}
	}
	return failed, nil
}

// Replayed 没有收尾工作：重放不对应任何保留的记录，原时段的缺口也不因重放而撤销。
func (*Frames) Replayed(context.Context, *telemetry.Retry) error { return nil }
