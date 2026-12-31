package uplink

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/semaphore"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Service 管理一个节点内的上行提交。每个尝试都复用同一信封，最终结果确定前只占用一个名额。
type Service struct {
	cfg                  conf.Uplink
	clock                clock.Clock
	parts                *Partitions
	publisher            biz.Publisher
	regular, unconfirmed *Budget
	input                []*semaphore.Weighted
	tasks                *biz.Tasks
	metrics              *telemetry.Metrics
	frames               biz.FramePublisher
	buffers              []buffer
}

// Option 启用可选的提交路径。
type Option func(*Service)

// WithFrames 启用常规遥测的攒帧路径，各分区仍由 Partitions.SetFraming 打开。
func WithFrames(frames biz.FramePublisher) Option {
	return func(s *Service) { s.frames, s.buffers = frames, make([]buffer, len(s.parts.states)) }
}

// New 将 QoS0 与其他流量的在途名额隔离。
func New(cfg conf.Uplink, parts *Partitions, pub biz.Publisher, clk clock.Clock,
	tasks *biz.Tasks, m *telemetry.Metrics, opts ...Option,
) *Service {
	input := make([]*semaphore.Weighted, len(parts.states))
	// 256 MiB 由各分区独享各自份额，即使分成 1024 份仍可接收最大 256 KiB 报文。
	for i := range input {
		input[i] = semaphore.NewWeighted((256 << 20) / int64(len(input)))
	}
	s := &Service{
		input: input,
		cfg:   cfg, clock: clk, parts: parts, publisher: pub, tasks: tasks, metrics: m,
		regular:     NewBudget(cfg.InflightPerNode, len(parts.states)),
		unconfirmed: NewBudget(cfg.QoS0Inflight, len(parts.states)),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// ReserveInput 在读正文前等待，连接关闭中断等待。每个成功的调用只向最终持有者移交一次。
func (s *Service) ReserveInput(ctx context.Context, id uuid.UUID, size int, deadline time.Time) (func(), error) {
	start := s.clock.Now()
	pool := s.input[s.publisher.Partition(id)]
	err := ctx.Err()
	if err == nil && !pool.TryAcquire(int64(size)) {
		// 网络时限不会中断信号量等待。只在争用时为本次读取的剩余时间建立定时器。
		if !deadline.IsZero() {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
		}
		err = pool.Acquire(ctx, int64(size))
	}
	s.metrics.ByteWaitDuration.Observe(s.clock.Since(start).Seconds())
	if err != nil {
		return nil, err
	}
	s.metrics.PublishBytes.Add(float64(size))
	return func() {
		s.metrics.PublishBytes.Sub(float64(size))
		pool.Release(int64(size))
	}, nil
}

// Record 只记录最终结果。调用方对进入提交路径之前被拒绝的报文使用该入口。
func (s *Service) Record(qos byte, result biz.Result) {
	s.metrics.Uplink.WithLabelValues(strconv.Itoa(int(qos)), string(result)).Inc()
}

// FireAndForget 提交一条 QoS0 上行，不等待空闲名额或 JetStream 确认。
func (s *Service) FireAndForget(ctx context.Context, e *biz.Envelope) biz.Ack {
	part := s.publisher.Partition(e.Session.DeviceID)
	if !s.unconfirmed.Try(part) {
		s.Record(0, biz.Unavailable)
		return biz.Ack{Result: biz.Unavailable}
	}
	if s.enframe(ctx, part, e, s.unconfirmed, nil, nil) {
		return biz.Ack{Result: biz.Queued}
	}
	s.parts.begin(part, direct, 1)
	start := s.clock.Now()
	future := s.publisher.Publish(ctx, e)
	finish := func() {
		defer s.unconfirmed.Release(part)
		defer s.parts.begin(part, direct, -1)
		select {
		case err := <-future:
			s.parts.Observe(part, err)
			s.Record(0, verdict(err))
			metrics.ObserveCtx(ctx, s.metrics.CommitDuration, s.clock.Since(start).Seconds())
		case <-s.tasks.Done():
			s.Record(0, biz.Unavailable)
		}
	}
	if !s.tasks.Go(finish) {
		finish()
	}
	return biz.Ack{Result: biz.Queued}
}

// Commit 同步处理 QoS2 和遗嘱。
func (s *Service) Commit(ctx context.Context, e *biz.Envelope) biz.Ack {
	pending := s.start(ctx, e, s.clock.Now())
	if pending == nil {
		return biz.Ack{Result: biz.Unavailable}
	}
	return pending.await(ctx)
}

// Delivered 在读循环取得节点与分区名额之后再异步等待，避免总线停顿时产生无界等待。
func (s *Service) Delivered(ctx context.Context, e *biz.Envelope) {
	p := s.start(ctx, e, s.clock.Now())
	if p != nil && !s.tasks.Go(func() { p.await(ctx) }) {
		p.release()
	}
}

// attempts 在时限内重复同一次发布。future 是还没有结果的尝试，时限先到时名额须保留到它结束。
type attempts struct {
	part     int
	lane     lane
	once     bool
	deadline time.Time
	send     func() <-chan error
	future   <-chan error
}

type submission struct {
	*Service
	attempts
	event     *biz.Envelope
	startTime time.Time
}

// admit 取得分区与节点名额，成功后由调用方归还。
func (s *Service) admit(ctx context.Context, part int, e *biz.Envelope, started time.Time) bool {
	acquired := s.regular.Acquire(ctx, part, s.tasks.Done())
	metrics.ObserveCtx(ctx, s.metrics.AdmissionDuration, s.clock.Since(started).Seconds())
	if !acquired {
		s.Record(e.Message.QoS, biz.Unavailable)
	}
	return acquired
}

func (s *Service) start(ctx context.Context, e *biz.Envelope, started time.Time) *submission {
	part := s.publisher.Partition(e.Session.DeviceID)
	if !s.admit(ctx, part, e, started) {
		return nil
	}
	return s.submit(ctx, part, e)
}

// submit 使用已取得的名额向 UPLINK 发起首次发布。
func (s *Service) submit(ctx context.Context, part int, e *biz.Envelope) *submission {
	p := &submission{Service: s, event: e, startTime: s.clock.Now()}
	p.attempts = attempts{part: part, lane: direct, once: s.parts.begin(part, direct, 1)}
	p.deadline = p.startTime.Add(s.window(p.once))
	p.send = func() <-chan error { return s.publisher.Publish(ctx, e) }
	p.future = p.send()
	return p
}

// window 返回提交时限。分区停顿时只尝试一次，让设备尽快得到失败应答。
func (s *Service) window(once bool) time.Duration {
	if once {
		return s.cfg.AttemptTimeout
	}
	return s.cfg.CommitTimeout
}

func (p *submission) release() {
	p.parts.begin(p.part, direct, -1)
	p.regular.Release(p.part)
}

// await 对晚到的 PubAck 不再写第二次确认。尚未收到结果时继续持有预算，直到异步发布器释放它。
func (p *submission) await(ctx context.Context) biz.Ack {
	result := p.retry(ctx, &p.attempts, p.tasks.Done())
	metrics.ObserveCtx(ctx, p.metrics.CommitDuration, p.clock.Since(p.startTime).Seconds())
	p.Record(p.event.Message.QoS, result)
	// 晚到的确认只需分区和结果，及时断开对原始载荷的引用。
	p.event, p.send = nil, nil
	if p.future == nil || !p.tasks.Go(p.late) {
		p.release()
	}
	return biz.Ack{Result: result}
}

func (p *submission) late() {
	defer p.release()
	select {
	case err := <-p.future:
		p.parts.Observe(p.part, err)
	case <-p.tasks.Done():
	}
}

// retry 等待在途的尝试，失败时退避重发。abandon 关闭时不再等待在途的尝试。
func (s *Service) retry(ctx context.Context, a *attempts, abandon <-chan struct{}) biz.Result {
	deadline := s.clock.NewTimer(s.clock.Until(a.deadline))
	defer deadline.Stop()
	for {
		select {
		case <-abandon:
			return biz.Unavailable
		case <-ctx.Done():
			return biz.Unavailable
		case <-deadline.C():
			return biz.Unavailable
		case err := <-a.future:
			a.future = nil
			s.parts.observe(a.part, a.lane, err)
			if err == nil || a.once || errors.Is(err, biz.ErrInvalidEnvelope) {
				return verdict(err)
			}
		}
		delay := min(s.cfg.RetryBackoff, s.clock.Until(a.deadline))
		if delay <= 0 || !biz.Delay(ctx, s.clock, delay, s.tasks.Done()) || !s.clock.Now().Before(a.deadline) {
			return biz.Unavailable
		}
		a.future = a.send()
	}
}

func verdict(err error) biz.Result {
	switch {
	case err == nil:
		return biz.Committed
	case errors.Is(err, biz.ErrInvalidEnvelope):
		return biz.Invalid
	default:
		return biz.Unavailable
	}
}
