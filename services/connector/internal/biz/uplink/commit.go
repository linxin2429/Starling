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
}

// New 将 QoS0 与其他流量的在途名额隔离。
func New(cfg conf.Uplink, parts *Partitions, pub biz.Publisher, clk clock.Clock,
	tasks *biz.Tasks, m *telemetry.Metrics,
) *Service {
	input := make([]*semaphore.Weighted, len(parts.states))
	// 256 MiB 由各分区独享各自份额，即使分成 1024 份仍可接收最大 256 KiB 报文。
	for i := range input {
		input[i] = semaphore.NewWeighted((256 << 20) / int64(len(input)))
	}
	return &Service{
		input: input,
		cfg:   cfg, clock: clk, parts: parts, publisher: pub, tasks: tasks, metrics: m,
		regular:     NewBudget(cfg.InflightPerNode, len(parts.states)),
		unconfirmed: NewBudget(cfg.QoS0Inflight, len(parts.states)),
	}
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
	s.parts.begin(part, 1)
	start := s.clock.Now()
	future := s.publisher.Publish(ctx, e)
	finish := func() {
		defer s.unconfirmed.Release(part)
		defer s.parts.begin(part, -1)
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

type submission struct {
	*Service
	event               *biz.Envelope
	startTime, deadline time.Time
	once                bool
	part                int
	future              <-chan error
}

func (s *Service) start(ctx context.Context, e *biz.Envelope, started time.Time) *submission {
	part := s.publisher.Partition(e.Session.DeviceID)
	acquired := s.regular.Acquire(ctx, part, s.tasks.Done())
	metrics.ObserveCtx(ctx, s.metrics.AdmissionDuration, s.clock.Since(started).Seconds())
	if !acquired {
		s.Record(e.Message.QoS, biz.Unavailable)
		return nil
	}
	once := s.parts.begin(part, 1)
	window := s.cfg.CommitTimeout
	if once {
		window = s.cfg.AttemptTimeout
	}
	now := s.clock.Now()
	return &submission{
		Service: s, event: e, part: part, once: once, startTime: now,
		deadline: now.Add(window), future: s.publisher.Publish(ctx, e),
	}
}

func (p *submission) release() {
	p.parts.begin(p.part, -1)
	p.regular.Release(p.part)
}

// await 对晚到的 PubAck 不再写第二次确认。尚未收到结果时继续持有预算，直到异步发布器释放它。
func (p *submission) await(ctx context.Context) biz.Ack {
	result := p.retry(ctx)
	metrics.ObserveCtx(ctx, p.metrics.CommitDuration, p.clock.Since(p.startTime).Seconds())
	p.Record(p.event.Message.QoS, result)
	// 晚到的确认只需分区和结果，及时断开对原始载荷的引用。
	p.event = nil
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

func (p *submission) retry(ctx context.Context) biz.Result {
	deadline := p.clock.NewTimer(p.clock.Until(p.deadline))
	defer deadline.Stop()
	for {
		select {
		case <-p.tasks.Done():
			return biz.Unavailable
		case <-ctx.Done():
			return biz.Unavailable
		case <-deadline.C():
			return biz.Unavailable
		case err := <-p.future:
			p.future = nil
			p.parts.Observe(p.part, err)
			if err == nil || p.once || errors.Is(err, biz.ErrInvalidEnvelope) {
				return verdict(err)
			}
		}
		delay := min(p.cfg.RetryBackoff, p.clock.Until(p.deadline))
		if delay <= 0 || !biz.Delay(ctx, p.clock, delay, p.tasks.Done()) || !p.clock.Now().Before(p.deadline) {
			return biz.Unavailable
		}
		p.future = p.publisher.Publish(ctx, p.event)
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
