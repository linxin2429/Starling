package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const (
	// TelemetryConsumer 是处理器在死信中使用的消费者名。它没有持久消费者，位置由标准化日志决定。
	TelemetryConsumer = "processor-telemetry"

	renewInterval = time.Second
	markInterval  = time.Second
	// idleInterval 后写入一帧空帧，使含有租户数据的旧末帧可以裁剪。
	idleInterval = 10 * time.Minute
	stepBudget   = 5 * time.Second
	backoffBase  = 100 * time.Millisecond
	backoffMax   = 10 * time.Second
	readFrames   = 256
	readBytes    = 4 << 20
)

// errRawLost 表示原始日志缺少尚未处理的帧。须按上行完整性设计核对并更换来源代，不能自动跳过。
var errRawLost = errors.New("processor: 原始日志缺少尚未处理的帧")

// errSuperseded 表示另一个副本已推进来源位置，本副本须重新读取末帧。
var errSuperseded = errors.New("processor: 分区已由其他副本推进")

// TelemetryPipeline 计算常规遥测并执行提交后动作。
type TelemetryPipeline interface {
	Assess(ctx context.Context, envs []biz.Envelope) ([]biz.Assessment, error)
	Settle(ctx context.Context, items []biz.Settlement) []biz.Result
}

// TelemetryDeps 是遥测日志处理器的依赖。
type TelemetryDeps struct {
	Log      *telemetry.Log
	State    *telemetry.State
	Divert   *telemetry.Diverter
	Pipeline TelemetryPipeline
	Metrics  *telemetry.Metrics
	Clock    clock.Clock
	Logger   *slog.Logger
	// Replica 在副本之间唯一，每次启动重新生成。
	Replica string
	// Ready 关闭后才开始处理，此前产品缓存收不到失效通知。
	Ready <-chan struct{}
}

// Telemetry 按分区把原始日志规范化后写入标准化日志（实现 app.Component）。
// 归属只用来避免重复计算，同一段来源只有一个结果由写入时比较末尾序号保证。
type Telemetry struct {
	TelemetryDeps
	consumers *Consumers
	frames    framer
	owners    *telemetry.Owners
	active    map[int]*lane // 只由 Run 所在协程访问
	budget    time.Duration // 一帧提交后动作的时限，测试中缩短
	started   chan struct{}
	once      sync.Once
}

// Telemetry 创建遥测日志处理器，与现有消费者共用信封校验和计数。
func (c *Consumers) Telemetry(deps TelemetryDeps) *Telemetry {
	return &Telemetry{
		TelemetryDeps: deps, consumers: c, budget: biz.BatchBudget,
		frames: framer{decoder: c.decoder, builder: mq.NewBuilder("connector", deps.Clock, nil)},
		owners: telemetry.NewOwners(deps.State, deps.Clock, deps.Replica, deps.Log.Partitions()),
		active: make(map[int]*lane), started: make(chan struct{}),
	}
}

// Name 返回组件名。
func (t *Telemetry) Name() string { return TelemetryConsumer }

// Started 在首次取得归属后关闭，说明登记、授权和产品缓存都已就绪。
func (t *Telemetry) Started() <-chan struct{} { return t.started }

// Run 维持归属并处理持有的分区。ctx 取消后保存来源位置并让出全部分区。
func (t *Telemetry) Run(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case <-t.Ready:
	}
	tick := t.Clock.NewTicker(renewInterval)
	defer tick.Stop()
	defer t.shutdown(ctx)
	var reported time.Time
	for {
		if err := t.balance(ctx); err != nil && ctx.Err() == nil && t.Clock.Since(reported) >= 10*time.Second {
			t.Logger.WarnContext(ctx, "分配遥测分区失败，继续处理现有分区", log.Err(err))
			reported = t.Clock.Now()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C():
		}
	}
}

func (t *Telemetry) balance(ctx context.Context) error {
	call, cancel := context.WithTimeout(ctx, stepBudget)
	defer cancel()
	held, err := t.owners.Renew(call, t.release)
	if err != nil {
		return err
	}
	keep := make(map[int]bool, len(held))
	for _, p := range held {
		keep[p] = true
		if t.active[p] == nil {
			t.start(p) //nolint:contextcheck // 分区的生命周期由 Run 管理，不随本次分配的时限结束
		}
	}
	for p := range t.active {
		if !keep[p] {
			t.release(p)
		}
	}
	t.once.Do(func() { close(t.started) })
	return nil
}

func (t *Telemetry) start(p int) {
	ctx, cancel := context.WithCancel(context.Background())
	l := &lane{
		t: t, p: p, cancel: cancel, done: make(chan struct{}),
		logger: t.Logger.With("partition", p),
	}
	t.active[p] = l
	t.Metrics.Held(p, true)
	go l.run(ctx)
}

func (t *Telemetry) release(p int) {
	if l := t.active[p]; l != nil {
		l.cancel()
		<-l.done
		delete(t.active, p)
		t.Metrics.Held(p, false)
	}
}

func (t *Telemetry) shutdown(ctx context.Context) {
	for _, l := range t.active {
		l.cancel()
	}
	for p := range t.active {
		t.release(p)
	}
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepBudget)
	defer cancel()
	if err := t.owners.Leave(call); err != nil {
		t.Logger.WarnContext(call, "让出遥测分区失败，等待心跳到期", log.Err(err))
	}
}

// lane 是一个分区的处理循环，全部字段只由它自己的协程访问。
type lane struct {
	t      *Telemetry
	p      int
	cancel context.CancelFunc
	done   chan struct{}
	logger *slog.Logger

	tail  telemetry.Tail
	mark  telemetry.Marked // KV 中的来源位置
	acted telemetry.Source // 已完成提交后动作的位置，每秒写入一次 KV
	saved time.Time
	wrote time.Time // 最近一次写入数据帧，或开始处理的时间
}

func (l *lane) run(ctx context.Context) {
	defer close(l.done)
	delay := backoffBase
	var reported time.Time
	for ctx.Err() == nil {
		before := l.tail.Sequence
		err := l.process(ctx)
		if ctx.Err() != nil {
			break
		}
		if l.tail.Sequence != before {
			delay = backoffBase
		}
		if errors.Is(err, telemetry.ErrConflict) {
			l.t.Metrics.Conflict(l.p)
		}
		l.t.Metrics.Stalled(l.p, true)
		if l.t.Clock.Since(reported) >= 10*time.Second {
			l.logger.WarnContext(ctx, "遥测分区中断，重新读取末帧", "source", l.tail.Through().String(), log.Err(err))
			reported = l.t.Clock.Now()
		}
		if !l.pause(ctx, delay) {
			break
		}
		delay = min(2*delay, backoffMax)
	}
	// 退出前写入来源位置，接管者不必重复执行末帧的动作。
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepBudget)
	defer cancel()
	if err := l.save(call); err != nil {
		l.logger.WarnContext(call, "退出时保存来源位置失败，接管者会重复执行末帧的提交后动作", log.Err(err))
	}
}

func (l *lane) pause(ctx context.Context, d time.Duration) bool {
	timer := l.t.Clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
		return true
	}
}

// process 从末帧恢复后持续处理，直到出错或停止。每次出错都重新读取末帧，不沿用内存中的来源位置：
// 写入结果不明时它可能已经生效，只更新序号再写会使同一段来源出现两次。
func (l *lane) process(ctx context.Context) error {
	if err := l.resume(ctx); err != nil {
		return err
	}
	from := l.tail.Through()
	reader, err := l.open(ctx, from, from.Sequence)
	if err != nil {
		return err
	}
	defer reader.close()
	l.t.Metrics.Stalled(l.p, false)
	for ctx.Err() == nil {
		entries, err := reader.next(ctx, l.wait(), biz.TelemetryBatch)
		if err != nil {
			return l.gap(ctx, err)
		}
		if len(entries) > 0 {
			err = l.commit(ctx, entries)
		} else {
			err = l.idle(ctx)
		}
		if err != nil {
			return err
		}
		l.t.Metrics.Lag(l.p, reader.behind(), l.t.Clock.Since(reader.written))
		if err := l.flush(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// wait 返回没有新帧时的等待时长。有尚未写入 KV 的位置时按写入间隔唤醒，否则窗口会一直等到下一条上报。
func (l *lane) wait() time.Duration {
	if l.acted != l.mark.Source {
		return markInterval
	}
	return max(markInterval, idleInterval-l.t.Clock.Since(l.wrote))
}

// resume 读取末帧，必要时补做它的提交后动作。前一帧的动作总是在提交下一帧之前完成，因此只需要处理末帧。
func (l *lane) resume(ctx context.Context) error {
	call, cancel := context.WithTimeout(ctx, stepBudget)
	defer cancel()
	// 先读来源位置，再读末帧。次序相反时，其他副本可能恰好在中间推进，使来源位置看起来超过末帧。
	mark, err := l.t.State.SourcePosition(call, l.p)
	if err != nil {
		return err
	}
	tail, err := l.t.Log.Tail(call, l.p)
	if err != nil {
		return err
	}
	l.tail, l.mark, l.wrote = tail, mark, l.t.Clock.Now()
	through := tail.Through()
	if !mark.Before(through) && mark.Source != through {
		return fmt.Errorf("%w: 来源位置 %s 超过末帧 %s", telemetry.ErrLost, mark.Source, through)
	}
	start := telemetry.SourceOf(tail.Frame.GetStart())
	if l.acted == through || mark.Source == through || start == through {
		// 末帧为空帧时没有动作可以补做，更早的动作在写入它之前已经完成。来源位置仍可能落后，随后写入 KV。
		l.acted = through
		return nil
	}
	l.acted = mark.Source
	reader, err := l.open(ctx, start, through.Sequence)
	if err != nil {
		return err
	}
	defer reader.close()
	entries, err := reader.through(ctx, through)
	if err != nil {
		// 原始帧已被裁剪，说明动作已由前一个持有者完成并推进了来源位置，重新读取即可。
		return l.gap(ctx, err)
	}
	if err := l.settle(ctx, tail.Frame, entries, nil); err != nil {
		return err
	}
	return l.save(ctx)
}

// gap 区分读取中断与真正的丢失。来源位置已越过要读的帧，说明本副本落后，重新读取末帧即可。
func (l *lane) gap(ctx context.Context, err error) error {
	missing, ok := errors.AsType[*telemetry.GapError](err)
	if !ok {
		return err
	}
	mark, markErr := l.t.State.SourcePosition(ctx, l.p)
	if markErr != nil {
		return errors.Join(err, markErr)
	}
	if missing.Got > missing.Want && mark.Complete() >= int64(missing.Want) { //nolint:gosec // 序号不超过 MaxInt64
		return errSuperseded
	}
	return fmt.Errorf("%w: %w", errRawLost, missing)
}

// commit 计算一批上报并写入一帧或多帧。每帧的提交后动作完成后才写入下一帧。
func (l *lane) commit(ctx context.Context, entries []entry) error {
	ctx, span := l.span(ctx, entries)
	defer span.End()
	results, err := l.assess(ctx, entries)
	if err != nil {
		return err
	}
	for len(entries) > 0 {
		f, n, err := l.publish(ctx, entries, results)
		if err != nil {
			return err
		}
		if err := l.settle(ctx, f, entries[:n], results[:n]); err != nil {
			return err
		}
		if err := l.flush(ctx); err != nil {
			return err
		}
		entries, results = entries[n:], results[n:]
	}
	return nil
}

// publish 写入一帧，返回它包含的上报数。压缩后仍过长或不满足契约时对半拆分，直到只剩出问题的那一条。
func (l *lane) publish(ctx context.Context, entries []entry, results []biz.Assessment) (*frame, int, error) {
	n := cut(results)
	for {
		f := assemble(entries[:n], results[:n])
		err := l.write(ctx, f)
		switch {
		case err == nil:
			return f, n, nil
		case !errors.Is(err, telemetry.ErrTooLarge) && !errors.Is(err, telemetry.ErrInvalid):
			return nil, 0, err
		case n > 1:
			n /= 2
		case results[0].Conclusion == biz.Isolated:
			return nil, 0, err
		default:
			// 单条上报的全部结果总在同一帧内，装不下或不满足契约就隔离，否则整个分区都会停在这里。
			results[0] = biz.Isolate("result_invalid")
		}
	}
}

// span 每帧一个，链接到帧内被采样的上报。
func (l *lane) span(ctx context.Context, entries []entry) (context.Context, trace.Span) {
	var links []trace.Link
	for i := range entries {
		if parent := entries[i].envelope.TraceParent; parent != nil && parent.IsSampled() {
			links = append(links, trace.Link{SpanContext: *parent})
		}
	}
	return otel.Tracer("processor").Start(ctx, "processor.HandleTelemetry", trace.WithLinks(links...))
}

// assess 计算一批，依赖不可用时原地等待。损坏的信封直接给出隔离结论，不影响其他上报。
func (l *lane) assess(ctx context.Context, entries []entry) ([]biz.Assessment, error) {
	envs := make([]biz.Envelope, 0, len(entries))
	for i := range entries {
		if entries[i].reason == "" {
			envs = append(envs, entries[i].envelope)
		}
	}
	var valid []biz.Assessment
	if err := l.persist(ctx, "计算遥测", func() (err error) {
		if len(envs) > 0 {
			valid, err = l.t.Pipeline.Assess(ctx, envs)
		}
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]biz.Assessment, len(entries))
	for i := range entries {
		if entries[i].reason != "" {
			out[i] = biz.Isolate(entries[i].reason)
			continue
		}
		out[i], valid = valid[0], valid[1:]
	}
	return out, nil
}

// write 写入一帧。日志写满时确定没有写入，可以原样重试，积压随之留在原始日志。其他错误都要重新读取末帧。
func (l *lane) write(ctx context.Context, f *frame) error {
	return l.persistIf(ctx, "写入标准化日志", func(err error) bool { return errors.Is(err, telemetry.ErrFull) }, func() error {
		// 停止时不取消已经发出的写入，否则结果不明，接管者要重复执行提交后动作。
		call, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepBudget)
		defer cancel()
		tail, err := l.t.Log.Append(call, l.p, l.tail, f)
		if err == nil {
			l.tail, l.wrote = tail, l.t.Clock.Now()
		}
		return err
	})
}

// settle 执行一帧的提交后动作。results 为空表示接管后补做，内容全部取自已提交的帧。
func (l *lane) settle(ctx context.Context, f *frame, entries []entry, results []biz.Assessment) error {
	items, dead, err := restore(f, entries, results)
	if err != nil {
		return err
	}
	// 停止时也要执行完。动作被取消时没有错误返回，位置照样推进，接管者不会补做。
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.t.budget)
	defer cancel()
	settled := l.t.Pipeline.Settle(call, items)
	if err := call.Err(); err != nil {
		// 超时后其余动作被跳过，但没有单独的错误。位置不能推进，重新读取末帧后补做。
		return fmt.Errorf("processor: 提交后动作没有按时完成: %w", err)
	}
	for i := range settled {
		l.t.consumers.observeResult(call, items[i].Envelope, settled[i].Label)
	}
	for i := range dead {
		if err := l.isolate(ctx, &dead[i]); err != nil {
			return err
		}
	}
	l.acted = telemetry.SourceOf(f.GetThrough())
	return nil
}

// isolate 把隔离的内容写入死信，直到成功。它是这条上报唯一的留存，不能跳过。
func (l *lane) isolate(ctx context.Context, d *deadEntry) error {
	if d.reason == biz.ReasonPanic {
		l.logger.ErrorContext(ctx, "处理上报时发生 panic，已隔离", "source", d.entry.at.String())
	}
	msg, err := l.t.frames.dead(ctx, l.p, &d.entry)
	if err != nil {
		return err
	}
	return l.persist(ctx, "写入死信", func() error {
		err := l.t.Divert.DeadUplink(ctx, TelemetryConsumer, l.p, d.entry.at, msg, d.reason)
		if errors.Is(err, nats.ErrMaxPayload) {
			// 只有超过上限的坏帧会走到这里。它无法保存，但缺口仍由读者按帧中的结论登记。
			l.logger.ErrorContext(ctx, "隔离的内容超过消息长度上限，无法写入死信", "source", d.entry.at.String())
			return nil
		}
		return err
	})
}

// idle 在长时间没有上报时写入空帧，让含有租户数据的旧末帧可以裁剪。
func (l *lane) idle(ctx context.Context) error {
	if l.tail.Frame == nil || len(l.tail.Frame.GetRecords())+len(l.tail.Frame.GetOutcomes()) == 0 ||
		l.t.Clock.Since(l.wrote) < idleInterval {
		return nil
	}
	return l.write(ctx, &frame{Through: l.tail.Frame.GetThrough()})
}

// flush 每秒写入一次来源位置。
func (l *lane) flush(ctx context.Context) error {
	if l.t.Clock.Since(l.saved) < markInterval {
		return nil
	}
	return l.save(ctx)
}

// save 把已完成动作的位置写入 KV。它晚于日志更新，只会偏小，因此可以每秒写一次。
func (l *lane) save(ctx context.Context) error {
	l.saved = l.t.Clock.Now()
	if !l.mark.Before(l.acted) {
		return nil
	}
	call, cancel := context.WithTimeout(ctx, stepBudget)
	defer cancel()
	mark, err := l.t.State.SaveSourcePosition(call, l.p, l.acted, l.mark.Revision)
	if err == nil {
		l.mark = mark
		return nil
	}
	// 写入可能已经生效，或已有其他副本推进。按读到的取值决定，不能覆盖更靠后的位置。
	now, readErr := l.t.State.SourcePosition(call, l.p)
	if readErr != nil {
		return errors.Join(err, readErr)
	}
	l.mark = now
	if l.acted.Before(now.Source) {
		return errSuperseded
	}
	return nil
}

// persist 原地重试到成功或停止，用于不能跳过的步骤。
func (l *lane) persist(ctx context.Context, what string, fn func() error) error {
	return l.persistIf(ctx, what, func(error) bool { return true }, fn)
}

func (l *lane) persistIf(ctx context.Context, what string, again func(error) bool, fn func() error) error {
	delay := backoffBase
	var reported time.Time
	for {
		err := fn()
		if err == nil {
			l.t.Metrics.Stalled(l.p, false)
			return nil
		}
		if ctx.Err() != nil || !again(err) {
			return err
		}
		l.t.Metrics.Stalled(l.p, true)
		if l.t.Clock.Since(reported) >= 10*time.Second {
			l.logger.WarnContext(ctx, what+"失败，原地等待", log.Err(err))
			reported = l.t.Clock.Now()
		}
		// 原地等待时也写入已完成的位置，否则已处理的原始帧不能裁剪。分区已被接管时不再等待。
		if err := l.flush(ctx); errors.Is(err, errSuperseded) {
			return err
		}
		if !l.pause(ctx, delay) {
			return ctx.Err()
		}
		delay = min(2*delay, backoffMax)
	}
}
