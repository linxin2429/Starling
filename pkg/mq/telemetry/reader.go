package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
)

const (
	tickInterval  = time.Second
	journalBudget = 5 * time.Second
	// refreshInterval 是位置没有变化时更新 KV 副本的间隔，须明显短于 aliveWithin。
	refreshInterval = LeaseTTL
	retryBase       = 200 * time.Millisecond
	retryMax        = 5 * time.Second
	// maxUncommitted 限制读者数据库不可用时内存中累积的未决数。
	maxUncommitted = 1024
)

// Frame 是交给读者处理的一帧。Corrupt 为真时 TelemetryFrame 为空，读者须登记整个分区的缺口。
type Frame struct {
	*eventv1.TelemetryFrame
	Sequence uint64
	Written  time.Time
	Corrupt  bool
}

// Failure 是一条没有写成功的记录。Index 是它在帧 records 中的下标。
type Failure struct {
	Index    int
	TenantID uuid.UUID
	// Permanent 表示重试不会改变结果，直接写入死信，不转存。
	Permanent bool
}

// Handler 处理连续的若干帧。同一分区的调用不会重叠，不同分区并发调用。
type Handler interface {
	// Handle 返回与 frames 一一对应的失败记录。只有其余记录都写成功后才能返回。
	// 依赖整体故障时返回错误，读者原地等待后重试同一批，不推进位置，也不转存。
	Handle(ctx context.Context, partition int, frames []Frame) ([][]Failure, error)
	// Lost 在确认丢失 [from, to] 之后登记缺口。返回错误时稍后重试。
	Lost(ctx context.Context, partition int, from, to uint64) error
}

// Holder 由必须保持同设备次序的读者实现。个别记录失败时，它和同设备之后的记录留在内存中等待重试，
// 其他设备继续处理，已提交的位置停在最早一条之前，退出后由接管者重读。这类读者不转存，Handle 不返回失败。
type Holder interface {
	// Settle 重试到期的记录，返回仍没有结论的最早一帧，0 表示没有。每批处理之后和空闲时调用。
	Settle(ctx context.Context, partition int) (held uint64, err error)
}

// ReaderOptions 定制读者。
type ReaderOptions struct {
	// Name 是读者名，也是名单、位置和重试 subject 中的标识。
	Name string
	// Owner 是本副本标识，每次启动重新生成。
	Owner uuid.UUID
	// MaxFrames 与 MaxBytes 限制一次处理的帧数和压缩后字节数。
	MaxFrames, MaxBytes int
	// KeepWithoutJournal 为真时，读者数据库不可用期间继续处理，只是暂不提交位置，恢复后可能重读。
	KeepWithoutJournal bool
	Logger             *slog.Logger
	Metrics            *Metrics
}

// Reader 是一个读者在本副本上的全部分区（实现 app.Component）。
type Reader struct {
	opts    ReaderOptions
	log     *Log
	state   *State
	journal Journal
	handler Handler
	divert  *Diversion
	clock   clock.Clock

	active    map[int]*session // 只由 Run 所在协程访问
	ready     chan struct{}
	readyOnce sync.Once
}

// NewReader 创建读者。d 只有在 h 实现 Holder、从不返回失败时才能为空。
func NewReader(l *Log, s *State, j Journal, h Handler, d *Diversion, opts ReaderOptions) *Reader {
	if opts.MaxFrames <= 0 {
		opts.MaxFrames = 32
	}
	if opts.MaxBytes <= 0 {
		opts.MaxBytes = 4 << 20
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Metrics == nil {
		opts.Metrics = NewMetrics(nil)
	}
	opts.Logger = opts.Logger.With("reader", opts.Name)
	return &Reader{
		opts: opts, log: l, state: s, journal: j, handler: h, divert: d, clock: l.clock,
		active: make(map[int]*session), ready: make(chan struct{}),
	}
}

// Name 返回组件名。
func (r *Reader) Name() string { return "telemetry-reader-" + r.opts.Name }

// Ready 在首次成功登记在线后关闭，说明数据库、授权和登记都已就绪。
func (r *Reader) Ready() <-chan struct{} { return r.ready }

// Run 维持归属并处理持有的分区，ctx 取消后提交位置并让出全部分区。
func (r *Reader) Run(ctx context.Context) error {
	tick := r.clock.NewTicker(tickInterval)
	defer tick.Stop()
	defer r.shutdown()
	var reported time.Time
	for {
		if err := r.balance(ctx); err != nil && ctx.Err() == nil && r.clock.Since(reported) >= 10*time.Second {
			r.opts.Logger.WarnContext(ctx, "分配日志分区失败", log.Err(err))
			reported = r.clock.Now()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C():
		}
	}
}

func (r *Reader) balance(ctx context.Context) error {
	for p, s := range r.active {
		select {
		case <-s.done:
			r.drop(p)
		default:
		}
	}
	call, cancel := context.WithTimeout(ctx, journalBudget)
	defer cancel()
	live, err := r.journal.Beat(call, r.opts.Name, r.opts.Owner)
	if err != nil {
		return fmt.Errorf("登记副本在线: %w", err)
	}
	want := share(r.log.Partitions(), live)
	held := make([]int, 0, len(r.active))
	for p := range r.active {
		held = append(held, p)
	}
	slices.Sort(held)
	// 其他副本加入后主动让出多余的分区。先停止处理并提交，再释放。
	for len(held) > want {
		p := held[len(held)-1]
		held = held[:len(held)-1]
		r.active[p].stop()
		r.drop(p)
	}
	for offset := range r.log.Partitions() {
		if len(r.active) >= want {
			break
		}
		// 从副本各自的位置开始找，减少同时启动时争抢同一个分区。
		p := (offset + int(r.opts.Owner[15])) % r.log.Partitions()
		if r.active[p] != nil {
			continue
		}
		claim, err := r.journal.Claim(call, r.opts.Name, p, r.opts.Owner)
		if err != nil {
			return fmt.Errorf("认领分区 %d: %w", p, err)
		}
		if claim != nil {
			r.start(claim) //nolint:contextcheck // 分区的生命周期由 Run 管理，不随本次分配的时限结束
		}
	}
	r.readyOnce.Do(func() { close(r.ready) })
	return nil
}

func (r *Reader) label(p int) []string { return []string{r.opts.Name, strconv.Itoa(p)} }

func (r *Reader) drop(p int) {
	delete(r.active, p)
	r.opts.Metrics.held.WithLabelValues(r.label(p)...).Set(0)
	r.opts.Metrics.stalled.WithLabelValues(r.label(p)...).Set(0)
	r.opts.Metrics.lagFrames.DeleteLabelValues(r.label(p)...)
	r.opts.Metrics.lagSeconds.DeleteLabelValues(r.label(p)...)
}

func (r *Reader) shutdown() {
	var g sync.WaitGroup
	for _, s := range r.active {
		g.Go(s.stop)
	}
	g.Wait()
	for p := range r.active {
		r.drop(p)
	}
}

func (r *Reader) start(claim *Claim) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &session{
		reader: r, claim: claim, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{}, 1),
		at: claim.Position, read: claim.Position, saved: claim.Position, renewed: r.clock.Now(),
		logger: r.opts.Logger.With("partition", claim.Partition),
	}
	r.active[claim.Partition] = s
	r.opts.Metrics.held.WithLabelValues(r.label(claim.Partition)...).Set(1)
	r.opts.Logger.Info("认领日志分区", "partition", claim.Partition, "position", claim.Position, "revision", claim.Revision)
	go s.run(ctx)
}

// session 是一次认领期间的处理。work 协程推进内存中的位置，commit 协程每秒提交一次。
type session struct {
	reader *Reader
	claim  *Claim
	cancel context.CancelFunc
	done   chan struct{}
	wake   chan struct{}
	logger *slog.Logger

	mu      sync.Mutex
	read    uint64 // 已交给处理器的帧，重新读取从它之后开始
	at      uint64 // 已连续处理完的帧，不超过 read
	open    []Open // 还没有提交的未决
	saved   uint64 // 已提交的位置
	renewed time.Time

	// 以下两项只由处理协程访问。
	unsettled []frameTime // 已读取、还没有越过的帧
	warned    time.Time   // 最近一次记录未决已满

	// 提交由定时协程和丢失核对共用。committing 保证同一批未决只登记一次，也保护以下字段。
	committing sync.Mutex
	mirror     uint64 // KV 副本的版本
	mirrored   uint64 // KV 副本的取值
	served     bool   // KV 副本是否已标记为有读者处理
	synced     bool
	touched    time.Time // 最近一次写入 KV 副本
}

type frameTime struct {
	sequence uint64
	written  time.Time
}

// stop 停止处理，等待最后一次提交与释放完成。
func (s *session) stop() {
	s.cancel()
	<-s.done
}

func (s *session) run(ctx context.Context) {
	defer close(s.done)
	defer s.cancel()
	var g sync.WaitGroup
	g.Go(func() {
		defer s.cancel()
		s.work(ctx)
	})
	fenced := s.commitLoop(ctx)
	s.cancel()
	g.Wait()
	if fenced {
		s.logger.Warn("日志分区已由其他副本接管，停止处理")
		return
	}
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalBudget)
	defer cancel()
	if err := s.commit(call); err != nil {
		s.logger.WarnContext(call, "退出时提交位置失败，接管者会重读这段数据", log.Err(err))
		if errors.Is(err, ErrFenced) {
			return
		}
	}
	if err := s.reader.journal.Release(call, s.claim); err != nil {
		s.logger.WarnContext(call, "释放日志分区失败，等待租约到期", log.Err(err))
	}
}

func (s *session) commitLoop(ctx context.Context) (fenced bool) {
	tick := s.reader.clock.NewTicker(tickInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-tick.C():
		case <-s.wake:
		}
		call, cancel := context.WithTimeout(ctx, journalBudget)
		err := s.commit(call)
		cancel()
		switch {
		case err == nil || ctx.Err() != nil:
		case errors.Is(err, ErrFenced):
			return true
		default:
			s.logger.WarnContext(ctx, "提交日志位置失败", log.Err(err))
		}
	}
}

// commit 提交已处理的位置与未决，然后更新供裁剪用的 KV 副本。副本更新失败只会推迟裁剪。
func (s *session) commit(ctx context.Context) error {
	s.committing.Lock()
	defer s.committing.Unlock()
	s.mu.Lock()
	at, open := s.at, slices.Clone(s.open)
	s.mu.Unlock()
	if err := s.reader.journal.Commit(ctx, s.claim, at, open); err != nil {
		return err
	}
	s.mu.Lock()
	s.open = s.open[len(open):]
	s.saved, s.renewed = at, s.reader.clock.Now()
	s.mu.Unlock()
	if err := s.publish(ctx, at); err != nil {
		s.logger.WarnContext(ctx, "更新裁剪位置失败，推迟裁剪", log.Err(err))
	}
	return nil
}

func (s *session) publish(ctx context.Context, at uint64) error {
	st, name, p := s.reader.state, s.reader.opts.Name, s.claim.Partition
	for range 3 {
		if !s.synced {
			got, err := st.ReaderPosition(ctx, name, p)
			if err != nil {
				return err
			}
			if got.Revision == 0 {
				return ErrUnregistered
			}
			s.mirrored, s.mirror, s.served, s.synced = got.Sequence, got.Revision, got.Served, true
		}
		// 位置没有变化时也要定期写入，表明该分区仍有读者处理，开关据此才能打开。
		if s.mirrored > at || (s.served && s.mirrored == at && s.reader.clock.Since(s.touched) < refreshInterval) {
			return nil
		}
		rev, err := st.SaveReaderPosition(ctx, name, p, at, s.mirror)
		if err == nil {
			s.mirrored, s.mirror, s.served, s.touched = at, rev, true, s.reader.clock.Now()
			return nil
		}
		// 上一个持有者可能刚写入，或本次结果不明，重新读取后再决定。
		s.synced = false
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return ErrStale
}

// advance 在一批处理完成后推进内存中的位置。held 是仍在内存中等待重试的最早一帧，位置停在它之前，0 表示没有。
// 有未决时立即提交。
func (s *session) advance(to, held uint64, open []Open) {
	s.mu.Lock()
	s.read = to
	if held > 0 {
		to = min(to, held-1)
	}
	s.at = max(s.at, to)
	s.open = append(s.open, open...)
	s.mu.Unlock()
	if len(open) > 0 {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

// writable 判断能否继续处理。读者数据库长时间不可用时，多数读者须停下，避免失去归属后仍在写入。
func (s *session) writable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.open) >= maxUncommitted {
		return false
	}
	return s.reader.opts.KeepWithoutJournal || s.reader.clock.Since(s.renewed) < LeaseTTL/2
}

func (s *session) stalled(on bool) {
	value := 0.0
	if on {
		value = 1
	}
	s.reader.opts.Metrics.stalled.WithLabelValues(s.reader.label(s.claim.Partition)...).Set(value)
}

// pause 等待退避时间，ctx 结束时返回 false。
func (s *session) pause(ctx context.Context, delay time.Duration) bool {
	timer := s.reader.clock.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C():
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *session) work(ctx context.Context) {
	delay := retryBase
	for ctx.Err() == nil {
		before := s.position()
		err := s.follow(ctx)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, ErrFenced) {
			return
		}
		s.stalled(true)
		s.logger.ErrorContext(ctx, "读取日志中断", "position", s.position(), log.Err(err))
		if s.position() != before {
			delay = retryBase
		}
		if !s.pause(ctx, delay) {
			return
		}
		delay = min(2*delay, retryMax)
	}
}

// position 返回已交给处理器的帧。读取中断后从它之后继续，内存中等待重试的记录不必重读。
func (s *session) position() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read
}

// verify 在开始读取前核对日志身份。同名重建后序号重新开始，续读会跳过或误认数据。
func (s *session) verify(ctx context.Context) error {
	b, err := s.reader.log.Bounds(ctx, mq.StreamTelemetry, s.claim.Partition)
	if err != nil {
		return err
	}
	if b.Last < s.position() || !b.Created.Truncate(time.Microsecond).Equal(s.claim.StreamSince) {
		return fmt.Errorf("%w: 末尾 %d，已处理到 %d", ErrLost, b.Last, s.position())
	}
	return nil
}

func (s *session) follow(ctx context.Context) error {
	if err := s.verify(ctx); err != nil {
		return err
	}
	r := s.reader
	f, err := r.log.Follow(ctx, mq.StreamTelemetry, s.claim.Partition, s.position())
	if err != nil {
		return err
	}
	defer f.Close()
	s.stalled(false)
	timer := r.clock.NewTimer(tickInterval)
	defer timer.Stop()
	var through *Source
	for {
		if err := s.waitWritable(ctx); err != nil {
			return err
		}
		timer.Reset(tickInterval)
		msgs, err := f.Next(ctx, timer.C(), r.opts.MaxFrames, r.opts.MaxBytes)
		if gap, ok := errors.AsType[*GapError](err); ok {
			return s.lost(ctx, gap)
		}
		if err != nil {
			return err
		}
		if len(msgs) == 0 {
			if err := s.settle(ctx, s.position(), nil); err != nil {
				return err
			}
			s.lag(0, nil)
			continue
		}
		frames, err := s.decode(msgs, &through)
		if err != nil {
			return err
		}
		if err := s.handle(ctx, frames); err != nil {
			return err
		}
		s.lag(msgs[len(msgs)-1].Pending+uint64(len(f.msgs)), frames)
	}
}

func (s *session) waitWritable(ctx context.Context) error {
	for !s.writable() {
		s.stalled(true)
		if !s.pause(ctx, retryBase) {
			return ctx.Err()
		}
	}
	s.stalled(false)
	return nil
}

// lag 发布落后量。unread 是还没有读取的帧数，frames 是刚处理的一批。保留在内存中的记录也算落后，
// 只看读取进度时，位置停住也显示没有积压。
func (s *session) lag(unread uint64, frames []Frame) {
	s.mu.Lock()
	at, read := s.at, s.read
	s.mu.Unlock()
	for i := range frames {
		s.unsettled = append(s.unsettled, frameTime{frames[i].Sequence, frames[i].Written})
	}
	done := slices.IndexFunc(s.unsettled, func(v frameTime) bool { return v.sequence > at })
	if done < 0 {
		done = len(s.unsettled)
	}
	s.unsettled = slices.Delete(s.unsettled, 0, done)
	var since time.Time
	switch {
	case len(s.unsettled) > 0:
		since = s.unsettled[0].written
	case unread > 0 && len(frames) > 0:
		since = frames[len(frames)-1].Written
	}
	age := time.Duration(0)
	if !since.IsZero() {
		age = max(0, s.reader.clock.Since(since))
	}
	label := s.reader.label(s.claim.Partition)
	s.reader.opts.Metrics.lagFrames.WithLabelValues(label...).Set(float64(unread + read - at))
	s.reader.opts.Metrics.lagSeconds.WithLabelValues(label...).Set(age.Seconds())
}

// decode 解码一批帧。损坏的帧交给读者登记缺口，来源区间不接续则说明单写者协议被破坏，必须停止。
func (s *session) decode(msgs []Message, through **Source) ([]Frame, error) {
	frames := make([]Frame, len(msgs))
	for i := range msgs {
		m := &msgs[i]
		frames[i] = Frame{Sequence: m.Sequence, Written: m.Time()}
		f, err := DecodeFrame(&m.Message)
		if err != nil || f.GetSourceEpoch() != s.claim.epochOf(s.reader.log) ||
			int(f.GetPartition()) != s.claim.Partition {
			frames[i].Corrupt = true
			*through = nil
			continue
		}
		if *through != nil && !Contiguous(**through, f) {
			return nil, fmt.Errorf("%w: 帧 %d 的来源区间不接续", ErrLost, m.Sequence)
		}
		next := SourceOf(f.GetThrough())
		*through = &next
		frames[i].TelemetryFrame = f
	}
	return frames, nil
}

func (c *Claim) epochOf(l *Log) string { return l.epoch.String() }

// handle 反复处理同一批，直到依赖恢复。个别记录失败时先转存或转入死信，再推进位置并登记未决。
func (s *session) handle(ctx context.Context, frames []Frame) error {
	r := s.reader
	var failed [][]Failure
	err := s.persist(ctx, "处理遥测帧", func() error {
		return guarded(func() (err error) {
			failed, err = r.handler.Handle(ctx, s.claim.Partition, frames)
			if err == nil && len(failed) != len(frames) {
				err = errors.New("telemetry: 处理结果与帧数不符")
			}
			return err
		})
	})
	if err != nil {
		return err
	}
	var open []Open
	for i, items := range failed {
		if len(items) == 0 {
			continue
		}
		o, err := s.fail(ctx, &frames[i], items, len(open))
		if err != nil {
			return err
		}
		if o != nil {
			open = append(open, *o)
		}
	}
	return s.settle(ctx, frames[len(frames)-1].Sequence, open)
}

// settle 重试内存中保留的记录，然后推进位置。
func (s *session) settle(ctx context.Context, read uint64, open []Open) error {
	var held uint64
	if h, ok := s.reader.handler.(Holder); ok {
		if err := s.persist(ctx, "重试保留的记录", func() error {
			return guarded(func() (err error) {
				held, err = h.Settle(ctx, s.claim.Partition)
				return err
			})
		}); err != nil {
			return err
		}
	}
	s.advance(read, held, open)
	return nil
}

// guarded 把处理器的 panic 转成错误。只有这个分区停止前进并告警，进程和其他分区继续。
func guarded(fn func() error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("telemetry: 处理时发生 panic: %v", v)
		}
	}()
	return fn()
}

// fail 处置一帧中没有写成功的记录。确定不能成功的直接转入死信，其余转存重试并返回未决。
// 分区的未决已满时也转入死信：每条未决都要占住重试消费者的一个在途名额，否则会一直排不上重试，窗口无法就绪。
func (s *session) fail(ctx context.Context, f *Frame, items []Failure, fresh int) (*Open, error) {
	r := s.reader
	if r.divert == nil {
		return nil, errors.New("telemetry: 读者没有重试流，不能返回失败的记录")
	}
	var dead, later []Failure
	for _, v := range items {
		if v.Permanent {
			dead = append(dead, v)
		} else {
			later = append(later, v)
		}
	}
	if len(later) > 0 {
		var full bool
		if err := s.persist(ctx, "统计未决", func() (err error) {
			full, err = s.full(ctx, fresh)
			return err
		}); err != nil {
			return nil, err
		}
		if full {
			if r.clock.Since(s.warned) >= 10*time.Second {
				s.logger.ErrorContext(ctx, "分区的未决已满，失败的记录不再重试", "frame", f.Sequence, "records", len(later))
				s.warned = r.clock.Now()
			}
			dead, later = items, nil
		}
	}
	// 死信和缺口先于转存。接管者重读时失败的记录可能不同，而转存的编号固定，只保留第一次的内容，
	// 因此转存之前，其余记录必须都已写入或登记缺口。
	if len(dead) > 0 {
		if err := s.persist(ctx, "失败记录转入死信", func() error {
			return r.divert.discard(ctx, r.opts.Name, s.claim.Partition, f, dead)
		}); err != nil {
			return nil, err
		}
		r.opts.Metrics.exhausted.WithLabelValues(r.opts.Name).Add(float64(len(dead)))
	}
	if len(later) == 0 {
		return nil, nil //nolint:nilnil // 没有未决
	}
	var o Open
	if err := s.persist(ctx, "转存失败记录", func() (err error) {
		o, err = r.divert.Divert(ctx, r.opts.Name, s.claim.Partition, f, later)
		return err
	}); err != nil {
		return nil, err
	}
	r.opts.Metrics.diverted.WithLabelValues(r.opts.Name).Add(float64(len(later)))
	return &o, nil
}

// full 判断分区的未决是否已达上限。fresh 是本批已转存、还没有交给提交协程的未决数。
func (s *session) full(ctx context.Context, fresh int) (bool, error) {
	// 与提交互斥。两次读取之间恰好完成一次提交时，同一批未决会算两次。
	s.committing.Lock()
	defer s.committing.Unlock()
	s.mu.Lock()
	fresh += len(s.open)
	s.mu.Unlock()
	call, cancel := context.WithTimeout(ctx, journalBudget)
	defer cancel()
	n, err := s.reader.journal.Unresolved(call, s.claim.Reader, s.claim.Partition)
	if err != nil && s.reader.opts.KeepWithoutJournal {
		// 这类读者在数据库不可用时仍要继续，只按还没有提交的未决判断。
		n, err = 0, nil
	}
	return n+fresh >= OpenLimit(s.reader.log.partitions), err
}

// persist 重试到成功或停止处理。归属由提交协程续租，等待依赖期间不会被误接管。
func (s *session) persist(ctx context.Context, what string, fn func() error) error {
	delay := retryBase
	var reported time.Time
	for {
		err := fn()
		if err == nil {
			s.stalled(false)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.stalled(true)
		if s.reader.clock.Since(reported) >= 10*time.Second {
			s.logger.WarnContext(ctx, what+"失败，原地等待", log.Err(err))
			reported = s.reader.clock.Now()
		}
		if !s.pause(ctx, delay) {
			return ctx.Err()
		}
		delay = min(2*delay, retryMax)
	}
}

// lost 先确认自己仍持有分区。已被接管时，要读的帧是在接管者处理完之后裁剪的，不是丢失。
func (s *session) lost(ctx context.Context, gap *GapError) error {
	call, cancel := context.WithTimeout(ctx, journalBudget)
	defer cancel()
	if err := s.commit(call); err != nil {
		if errors.Is(err, ErrFenced) {
			s.cancel()
		}
		return err
	}
	if gap.Got <= gap.Want {
		return fmt.Errorf("%w: %w", ErrLost, gap)
	}
	s.logger.ErrorContext(ctx, "标准化日志缺少尚未处理的帧，登记缺口", "from", gap.Want, "to", gap.Got-1)
	s.reader.opts.Metrics.gaps.WithLabelValues(s.reader.opts.Name).Add(float64(gap.Got - gap.Want))
	if err := s.persist(ctx, "登记缺口", func() error {
		return s.reader.handler.Lost(ctx, s.claim.Partition, gap.Want, gap.Got-1)
	}); err != nil {
		return err
	}
	return s.settle(ctx, gap.Got-1, nil)
}
