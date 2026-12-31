package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 消费者默认参数。
const (
	DefaultAckWait         = 30 * time.Second
	DefaultMaxDeliver      = 8
	DefaultMaxAckPending   = 1000
	DefaultBatchSize       = 64
	DefaultDedupTTL        = 24 * time.Hour
	DefaultMetricsInterval = 15 * time.Second
	// settleTimeout 是 Ack / Nak / DLQ 发布等收尾操作的超时。
	settleTimeout = 10 * time.Second
	// fetchErrorWait 是拉取出现暂时性错误后的等待时长。
	fetchErrorWait = time.Second
	// leaseWaitMargin 是最后一次投递等待他处租约结束时，在剩余租期之外多等的时长。
	leaseWaitMargin = 10 * time.Millisecond
	// pullExpires 是单次拉取请求在服务端等待消息的上限。
	pullExpires = 5 * time.Second
	// minAckMargin 是 AckWait 中至少留给续期与确认的比例（1/5）：HandlerTimeout 不得超过 AckWait 的 80%。
	minAckMargin = 5
)

// DLQ 原因分类（Iot-Dlq-Reason 与 iot_mq_dlq_messages_total 的 reason 标签）。
const (
	DLQReasonPermanent  = "permanent"
	DLQReasonMaxDeliver = "max_deliver"
	DLQReasonAdvisory   = "max_deliver_advisory"
)

const (
	dlqStageDelivery        = "delivery"
	dlqStageAdvisoryRead    = "advisory_read"
	dlqStageAdvisoryPublish = "advisory_publish"
)

// errDuplicate 表示 inbox 判定消息已处理完成。
var errDuplicate = errors.New("mq: 重复消息")

// errDedupBusy 表示同一 mid 的另一次处理仍持有 inbox 租约（处理中）。
var errDedupBusy = errors.New("mq: 同一消息正在处理中")

// Handler 处理一条 JetStream 消息。返回值语义见 Consumer。
type Handler func(ctx context.Context, d *Delivery) error

// BatchHandler 按接收顺序处理一批消息，结果必须与 ds 等长同序，逐条沿用 Handler 的确认语义。
// 一批中可能有多个租户，不能复用首条消息的身份。每条消息的租户与追踪上下文由 Delivery.Context 还原。
type BatchHandler func(ctx context.Context, ds []*Delivery) []error

// Deduper 是消费端去重存储（mq/inbox 的 Valkey 与内存实现满足该接口）。
// 每个键有「处理中」（带租期）与「已完成」两种状态：处理中的消息稍后重投，已完成的消息直接确认。
type Deduper interface {
	// Acquire 原子地以 lease 为租期登记「处理中」。acquired 为 true 表示键不存在（或已过期）并已取得租约；
	// 为 false 时键已存在：inProgress 大于 0 表示另一次处理仍持有租约（值为剩余租期），等于 0 表示已处理完成。
	Acquire(ctx context.Context, key string, lease time.Duration) (acquired bool, inProgress time.Duration, err error)
	// Complete 把 key 登记为「已完成」并保留 ttl（覆盖处理中的租约）。
	Complete(ctx context.Context, key string, ttl time.Duration) error
	// Release 删除 key，释放处理中的租约，使重投可以再次处理。
	Release(ctx context.Context, key string) error
}

// Delivery 是一次 JetStream 投递。
type Delivery struct {
	Message
	msg     jetstream.Msg
	meta    *jetstream.MsgMetadata
	service string
}

// Stream 返回消息所在的 stream，缺少元数据时返回空字符串。
func (d *Delivery) Stream() string {
	if d.meta == nil {
		return ""
	}
	return d.meta.Stream
}

// Sequence 返回消息在 stream 中的序号，缺少元数据时返回 0。
func (d *Delivery) Sequence() uint64 {
	if d.meta == nil {
		return 0
	}
	return d.meta.Sequence.Stream
}

// NumDelivered 返回投递次数（首次投递为 1）。
func (d *Delivery) NumDelivered() uint64 { return d.meta.NumDelivered }

// InProgress 通知服务端消息仍在处理中，重置 AckWait 计时；长耗时处理应定期调用（MQ-48）。
func (d *Delivery) InProgress() error {
	if err := d.msg.InProgress(); err != nil {
		return fmt.Errorf("mq: 延长确认期限: %w", err)
	}
	return nil
}

// ConsumerSpec 是消费者配置。durable 在每个 stream 上各建一个（MQ-45）。
type ConsumerSpec struct {
	// Service 为服务名，用于 DLQ subject dlq.{svc}.{durable} 与系统主体 system:<svc>；必填。
	Service string
	// Durable 为 durable 名（kebab-case 的 <svc>-<用途>，MQ-45）；必填。
	Durable string
	// Streams 为要消费的 stream，例如 EventsStreamNames(P)；必填。
	Streams []string
	// FilterSubjects 为过滤 subject（可含通配符）；为空表示 stream 的全部 subject。
	FilterSubjects []string
	// AckWait 为确认等待时长，默认 30s（MQ-48）。
	AckWait time.Duration
	// HandlerTimeout 为单条消息或整批消息的处理超时，默认 AckWait 的一半；不得超过 AckWait 的 80%，
	// 余量用于给已拉取、尚未开始处理的消息续期（InProgress）与确认。
	HandlerTimeout time.Duration
	// MaxDeliver 为最大投递次数，默认 8（有副作用的消费者建议 5，MQ-50）。
	MaxDeliver int
	// Unlimited 为 true 时服务端不限制投递次数，MaxDeliver 须留空。处理方必须自己持久记录次数并在用尽后收尾，
	// 否则坏消息会一直重投。只用于遥测重试（遥测日志设计 §4.3）。
	Unlimited bool
	// BackOff 为 consumer 级的 ack 超时重投间隔（可选，一般不需要，MQ-49）。
	BackOff []time.Duration
	// MaxAckPending 为在途消息上限（背压，MQ-53），默认 1000。
	MaxAckPending int
	// BatchSize 为每次拉取的消息数，默认 64。已拉取、尚未开始处理的消息由消费者定期 InProgress 续期，
	// 不会因排队超过 AckWait 而被服务端重投。
	BatchSize int
	// Concurrency 为每个 stream 的并发处理数，默认 1。
	Concurrency int
	// Retry 为普通错误的重投退避，默认基础 1s、上限 5 分钟。
	Retry Backoff
	// DisableDLQ 为 true 时永久错误与超过 MaxDeliver 的消息直接 Term，不写 DLQ（仅限辅助数据，如 TRACE）。
	DisableDLQ bool
	// DisableAdvisory 为 true 时不订阅 MAX_DELIVERIES 通告补转 DLQ（账号无相应权限时使用）。
	DisableAdvisory bool
	// Dedup 为可选的 inbox 去重存储：以 <durable>:<ce-id> 为键，处理期间以 HandlerTimeout 为租期登记「处理中」，
	// 处理成功后登记「已完成」并保留 DedupTTL，处理失败时释放。
	Dedup Deduper
	// DedupFailOpen 为 true 时去重存储不可用即跳过去重直接处理（依赖下游幂等兜底）。为 false（默认）时
	// 先按退避重投等待存储恢复，最后一次投递（NumDelivered 达到 MaxDeliver）仍不可用时跳过去重直接处理：
	// 去重存储故障不会使消息进入 DLQ。
	DedupFailOpen bool
	// DedupTTL 为去重记录保留时长，默认 24h，须不短于源 stream 的保留时长。
	DedupTTL time.Duration
	// DeliverPolicy 为首次创建 durable 时的起始位置，默认全部。
	DeliverPolicy jetstream.DeliverPolicy
	// MetricsInterval 为积压指标的刷新间隔，默认 15s。
	MetricsInterval time.Duration
	// Handler 为单条消息处理函数，与 BatchHandler 二选一。
	Handler Handler
	// BatchHandler 为批量处理函数，不能与 Dedup 一起使用，Concurrency 为每个 stream 的并发批数。
	BatchHandler BatchHandler
	// MaxBatch 为批量处理时一次调用最多交付的消息数。
	MaxBatch int
	// MaxWait 为批量处理时从首条消息开始凑批的时长上限。
	MaxWait time.Duration
	// BindExisting 仅允许绑定预置且参数匹配的 durable，缺失时不能自动新建或更新。
	BindExisting bool
	// OnGap 为可选的缺口回调，用于消费者维护的派生状态在漏消息时自行修复（如 apigw 覆盖吊销纪元，ADR-0031）。
	// 确保 durable 时，若 durable 将新建（不存在），或已存在但有消息可能遗漏（见 CoveredUntil），
	// 在创建或开始拉取之前调用。返回错误时不创建、不拉取，
	// 退避后重新确保。进程重启、重试与多副本并发启动都可能让它重复执行，须幂等。为 nil 时不做缺口判定。
	// durable 新建且 DeliverPolicy 为 DeliverNew 时，durable 按起始序号创建，起点是回调之前记录的 stream 位置，
	// 回调执行期间发布的消息不会丢失（可能重复投递，由消费端幂等吸收）。
	OnGap func(ctx context.Context) error
	// CoveredUntil 可选，仅与 OnGap 一起使用。返回派生状态已覆盖的发布时刻（含），零值表示没有覆盖。
	// 有消息被删除时，流中最早消息的时间（空流取 LastTime）不晚于此时刻则无缺口。返回错误时退避重试。
	// 未配置时沿用 AckFloor.Stream + 1 < FirstSeq 判定。
	CoveredUntil func(ctx context.Context) (time.Time, error)
	// OnDeadLetter 为可选的 DLQ 回调：消息经 Permanent、超过 MaxDeliver、MAX_DELIVERIES 通告补转三条路径
	// 写入 DLQ 成功（含命中去重窗口的重复写入）时同步调用，至少调用一次，须幂等，class 为
	// DLQReasonPermanent / DLQReasonMaxDeliver / DLQReasonAdvisory。首次写入 DLQ 后、回调或 Term
	// 执行前进程退出时，重投或通告补转仍会触发该回调。回调可能由不同分区、同一批的转存协程或通告
	// 并发调用。不得阻塞（只置标记，由后台组件处理），也不得在返回后继续使用 ctx。
	OnDeadLetter func(ctx context.Context, class string)
}

func (s ConsumerSpec) withDefaults() ConsumerSpec {
	if s.AckWait <= 0 {
		s.AckWait = DefaultAckWait
	}
	if s.HandlerTimeout <= 0 {
		s.HandlerTimeout = s.AckWait / 2
	}
	if s.MaxDeliver == 0 && s.Unlimited {
		s.MaxDeliver = unlimitedDeliver
	}
	if s.MaxDeliver == 0 {
		s.MaxDeliver = DefaultMaxDeliver
	}
	if s.MaxAckPending <= 0 {
		s.MaxAckPending = DefaultMaxAckPending
	}
	if s.BatchSize <= 0 {
		s.BatchSize = DefaultBatchSize
	}
	if s.Concurrency <= 0 {
		s.Concurrency = 1
	}
	if s.BatchHandler == nil {
		s.MaxBatch = 1
	}
	if s.Retry.Base <= 0 && s.Retry.Max <= 0 {
		s.Retry = DefaultBackoff()
	}
	if s.DedupTTL <= 0 {
		s.DedupTTL = DefaultDedupTTL
	}
	if s.MetricsInterval <= 0 {
		s.MetricsInterval = DefaultMetricsInterval
	}
	return s
}

func (s ConsumerSpec) validate() error {
	var errs []error
	if !validToken(s.Service) {
		errs = append(errs, fmt.Errorf("服务名 %q 不合规（只允许 [a-z0-9_-]）", s.Service))
	}
	if !validToken(s.Durable) {
		errs = append(errs, fmt.Errorf("durable 名 %q 不合规（只允许 [a-z0-9_-]）", s.Durable))
	}
	if len(s.Streams) == 0 {
		errs = append(errs, errors.New("stream 列表不能为空"))
	}
	for _, f := range s.FilterSubjects {
		if err := ValidateFilter(f); err != nil {
			errs = append(errs, err)
		}
	}
	if err := s.validateHandlers(); err != nil {
		errs = append(errs, err)
	}
	switch {
	case s.Unlimited && s.MaxDeliver != unlimitedDeliver:
		errs = append(errs, fmt.Errorf("设置 Unlimited 时 MaxDeliver 须留空，实际为 %d", s.MaxDeliver))
	case !s.Unlimited && s.MaxDeliver <= 0:
		errs = append(errs, fmt.Errorf("MaxDeliver 必须为正，实际为 %d", s.MaxDeliver))
	}
	if s.HandlerTimeout > s.AckWait-s.AckWait/minAckMargin {
		errs = append(errs, fmt.Errorf("HandlerTimeout（%s）不得超过 AckWait（%s）的 80%%", s.HandlerTimeout, s.AckWait))
	}
	if len(s.BackOff) > 0 && !s.Unlimited && s.MaxDeliver <= len(s.BackOff) {
		errs = append(errs, errors.New("配置 BackOff 时 MaxDeliver 必须大于 BackOff 的长度"))
	}
	return errors.Join(errs...)
}

// unlimitedDeliver 是服务端配置中表示不限次数的取值。
const unlimitedDeliver = -1

// exhausted 判断投递次数是否用尽。不限次数的消费者永远不会用尽。
func (s ConsumerSpec) exhausted(delivered uint64) bool {
	return !s.Unlimited && delivered >= uint64(s.MaxDeliver) //nolint:gosec // MaxDeliver 已校验为正数
}

func (s ConsumerSpec) validateHandlers() error {
	switch {
	case (s.Handler == nil) == (s.BatchHandler == nil):
		return errors.New("handler 与 BatchHandler 必须且只能设置一个")
	case s.BatchHandler != nil && s.Dedup != nil:
		return errors.New("BatchHandler 不能与 Dedup 同时配置")
	case s.BatchHandler != nil && (s.MaxBatch <= 0 || s.MaxWait <= 0):
		return errors.New("配置 BatchHandler 时 MaxBatch 与 MaxWait 必须为正数")
	case s.BindExisting && s.OnGap != nil:
		return errors.New("BindExisting 不能与 OnGap 同时设置")
	case s.CoveredUntil != nil && s.OnGap == nil:
		return errors.New("CoveredUntil 需要同时设置 OnGap")
	default:
		return nil
	}
}

// Consumer 是 JetStream pull consumer 组件（实现 app.Component）：在每个 stream 上幂等创建 durable
// （失败按 1s 起、上限 30s 退避重试，不让进程退出；见 Run），每次拉取至多 BatchSize 条消息，
// 由 Concurrency 个协程逐条或按批处理，并按 handler 的返回值处理：
//
//   - nil：Ack；
//   - ErrSkip（如不认识的 ce-type）、inbox 判定已处理完成：Ack，计为 skipped；
//   - inbox 判定同一消息正在别处处理：按剩余租期（以 HandlerTimeout 为上限）NakWithDelay；
//     最后一次投递时先在本地等待租约结束再判定一次，仍在处理中才按 MaxDeliver 转入 DLQ；
//   - Retry(err, delay)：NakWithDelay(delay)；
//   - Hold(err)：暂停时保留到恢复，未暂停时按普通错误处理；
//   - Permanent(err)：发布到 DLQ（收到 PubAck）后 Term；
//   - 其他错误：按投递次数指数退避后 Nak；
//   - 已达 MaxDeliver 仍失败：发布到 DLQ 后 Term。转存未确认则 Nak 并报告源序号，此时不能依赖再次投递。
//
// 排队、凑批与保留的消息周期调用 InProgress，排队时间不计入 AckWait。每个流的本地在途消息数
// 至多约为 BatchSize + Concurrency × MaxBatch（逐条模式 MaxBatch 视为 1）。
// 单条处理的 ctx 续接消息的追踪上下文，携带租户与系统主体；批量处理使用 Delivery.Context（MQ-52）。
// ctx 取消后停止拉取，已开始处理的消息完成后再确认；排队消息在非暂停状态下 Nak 交还（MQ-62、MQ-63）。
type Consumer struct {
	conn        *Conn
	spec        ConsumerSpec
	logger      *slog.Logger
	pub         *Publisher
	ensureRetry Backoff // 确保 durable 失败后的重试退避
	ready       chan struct{}
	readyOnce   sync.Once
	mu          sync.Mutex
	stream      map[string]jetstream.Stream
	queues      map[*msgQueue]struct{}
	paused      bool
}

// 确保 durable 失败后的重试退避：1s 起翻倍，上限 30s（ADR-0031 约定 3）。
const (
	ensureRetryBase = time.Second
	ensureRetryMax  = 30 * time.Second
)

// NewConsumer 校验配置并创建消费者组件；durable 在 Run 时创建或更新。
func NewConsumer(conn *Conn, spec ConsumerSpec) (*Consumer, error) {
	spec = spec.withDefaults()
	if err := spec.validate(); err != nil {
		return nil, fmt.Errorf("mq: 消费者配置非法: %w", err)
	}
	preinitDLQ(conn.metrics, spec)
	conn.metrics.replayed.WithLabelValues(spec.Durable)
	conn.metrics.observePause(spec.Durable, spec.Streams, false)
	conn.metrics.ensureErrors.WithLabelValues(spec.Durable) // 预置为 0，首次失败即可被 increase() 观察到
	return &Consumer{
		conn:        conn,
		spec:        spec,
		logger:      conn.logger.With("consumer", spec.Durable),
		pub:         NewPublisher(conn, PublisherOptions{Service: spec.Service}),
		ensureRetry: Backoff{Base: ensureRetryBase, Max: ensureRetryMax},
		ready:       make(chan struct{}),
		stream:      make(map[string]jetstream.Stream, len(spec.Streams)),
		queues:      make(map[*msgQueue]struct{}, len(spec.Streams)),
	}, nil
}

// preinitDLQ 预置转存原因和未确认阶段的零值，抓取后 increase() 才能观察到首次增长。
func preinitDLQ(m *Metrics, spec ConsumerSpec) {
	if spec.DisableDLQ {
		return
	}
	reasons := []string{DLQReasonPermanent, DLQReasonMaxDeliver}
	if !spec.DisableAdvisory {
		reasons = append(reasons, DLQReasonAdvisory)
	}
	for _, r := range reasons {
		m.dlq.WithLabelValues(spec.Service, spec.Durable, r)
	}
	// 一个服务可跨 1024 个分区、多个 durable，未确认告警只按服务和阶段计数（OBS-12）。
	m.dlqUnconfirmed.WithLabelValues(spec.Service, dlqStageDelivery)
	if !spec.DisableAdvisory {
		m.dlqUnconfirmed.WithLabelValues(spec.Service, dlqStageAdvisoryRead)
		m.dlqUnconfirmed.WithLabelValues(spec.Service, dlqStageAdvisoryPublish)
	}
}

// Name 返回组件名。
func (c *Consumer) Name() string { return "mq-consumer-" + c.spec.Durable }

// Ready 返回首次启动完成时关闭的通道，此时全部流的 durable 已建立、启用的通告已订阅、消费循环已启动。
// 启动完成前取消或失败不会关闭通道。调用方应同时等待 ctx 取消或 Run 返回，运行期故障以 Run 返回值为准。
func (c *Consumer) Ready() <-chan struct{} { return c.ready }

// Pause 暂停所有流的拉取和新处理，不中断在途拉取与 handler，排队消息保持续期。可并发重复调用。
func (c *Consumer) Pause() { c.setPaused(true) }

// Resume 恢复全部流，每个流按本地接收顺序交还保留的消息，无需重新创建 durable。可并发重复调用。
func (c *Consumer) Resume() { c.setPaused(false) }

func (c *Consumer) setPaused(paused bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.paused == paused {
		return
	}
	c.paused = paused
	for q := range c.queues {
		q.setPaused(paused)
	}
	c.conn.metrics.observePause(c.spec.Durable, c.spec.Streams, paused)
}

// Run 确保各 stream 上的 durable、订阅 MAX_DELIVERIES 通告并开始消费，阻塞直到 ctx 取消且在途消息处理完成。
//
// 确保阶段（查询 durable、缺口回调 OnGap、创建或更新）任一步失败都按 1s 起、上限 30s 退避重试，
// 计 iot_mq_consumer_ensure_errors_total{consumer} 并记 WARN 日志，不返回错误（依赖暂时不可用不让进程退出）；
// 全部 stream 确保成功后才订阅通告并开始拉取。确保期间 ctx 取消时直接返回 nil。
func (c *Consumer) Run(ctx context.Context) error {
	consumers := make(map[string]jetstream.Consumer, len(c.spec.Streams))
	for _, name := range c.spec.Streams {
		cons, ok := c.ensureWithRetry(ctx, name)
		if !ok {
			return nil // 确保期间 ctx 已取消：尚未开始消费，正常退出
		}
		consumers[name] = cons
	}
	if !c.spec.DisableAdvisory && !c.spec.DisableDLQ {
		confirm := c.conn.SubscriptionBarrier()
		subs, err := c.subscribeAdvisories()
		if err != nil {
			return err
		}
		defer func() {
			for _, s := range subs {
				_ = s.Unsubscribe() // 退出时尽力取消订阅，连接关闭时会自动清理
			}
		}()
		if err := confirm(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("mq: 确认 MAX_DELIVERIES 通告订阅: %w", err)
		}
	}
	g, gctx := errgroup.WithContext(ctx)
	for name, cons := range consumers {
		g.Go(func() error { return c.consume(gctx, name, cons) })
	}
	g.Go(func() error { return c.refreshMetrics(gctx, consumers) })
	if gctx.Err() == nil {
		c.readyOnce.Do(func() { close(c.ready) })
	}
	if err := g.Wait(); err != nil {
		return fmt.Errorf("mq: 消费者 %s: %w", c.spec.Durable, err)
	}
	return nil
}

// SubscriptionBarrier 在订阅前调用，返回的函数在订阅后等待服务器处理全部 SUB。
// NATS 对权限与订阅上限的拒绝通过异步错误返回，Flush 成功只确认 PONG。
// 共享连接上并发发生的新权限拒绝也会使确认失败，以免在缓存失效订阅不完整时开放入口。
func (c *Conn) SubscriptionBarrier() func(context.Context) error {
	before := c.nc.LastError()
	return func(ctx context.Context) error {
		if err := c.Flush(ctx); err != nil {
			return err
		}
		err := c.nc.LastError()
		if errors.Is(err, nats.ErrMaxSubscriptionsExceeded) ||
			(errors.Is(err, nats.ErrPermissionViolation) && !errors.Is(err, before)) {
			return err
		}
		return nil
	}
}

// ensureWithRetry 确保 stream 上的 durable，失败按 ensureRetry 退避重试直到成功；ctx 取消时返回 false。
func (c *Consumer) ensureWithRetry(ctx context.Context, streamName string) (jetstream.Consumer, bool) {
	for attempt := uint64(1); ; attempt++ {
		cons, err := c.ensure(ctx, streamName)
		if err == nil {
			return cons, true
		}
		if ctx.Err() != nil {
			return nil, false
		}
		c.conn.metrics.ensureErrors.WithLabelValues(c.spec.Durable).Inc()
		delay := c.ensureRetry.Delay(attempt)
		c.logger.WarnContext(ctx, "确保 durable 失败，稍后重试", "stream", streamName, "attempt", attempt,
			"delay", delay.String(), log.Err(err))
		select {
		case <-c.conn.clock.After(delay):
		case <-ctx.Done():
			return nil, false
		}
	}
}

// ensure 在 stream 上幂等创建或更新 durable（MQ-11：durable 由所属服务启动时维护）。
// 配置了 OnGap 时先判定缺口，有缺口则回调成功后才创建或更新。
//
// 配置了 OnGap 且 DeliverPolicy 为 DeliverNew 时，新建的 durable 改为按起始序号投递，起点是回调之前记录的
// stream 位置（LastSeq + 1）：回调执行期间发布的消息不会因 DeliverNew 而丢失（快照与回调之间的消息会再投递
// 一次，由消费端幂等吸收）。durable 已存在时沿用其投递起点（服务端不允许修改 DeliverPolicy 与 OptStartSeq）；
// 多副本并发新建时后到者因起点不同被拒，重试时按已存在处理。
func (c *Consumer) ensure(ctx context.Context, streamName string) (jetstream.Consumer, error) {
	s, err := c.conn.js.Stream(ctx, streamName)
	if err != nil {
		return nil, fmt.Errorf("mq: 获取 stream %s: %w", streamName, err)
	}
	c.mu.Lock()
	c.stream[streamName] = s
	c.mu.Unlock()
	if c.spec.BindExisting {
		return c.spec.bind(ctx, s)
	}
	var (
		startSeq uint64
		existing *jetstream.ConsumerInfo
	)
	if c.spec.OnGap != nil {
		if startSeq, existing, err = c.checkGap(ctx, s); err != nil {
			return nil, err
		}
	}
	cfg := jetstream.ConsumerConfig{
		Durable:        c.spec.Durable,
		Description:    "由 pkg/mq 维护：" + c.spec.Service,
		DeliverPolicy:  c.spec.DeliverPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        c.spec.AckWait,
		MaxDeliver:     c.spec.MaxDeliver,
		BackOff:        c.spec.BackOff,
		MaxAckPending:  c.spec.MaxAckPending,
		FilterSubjects: c.spec.FilterSubjects,
	}
	switch {
	case startSeq > 0 && c.spec.DeliverPolicy == jetstream.DeliverNewPolicy:
		cfg.DeliverPolicy, cfg.OptStartSeq = jetstream.DeliverByStartSequencePolicy, startSeq
	case existing != nil:
		cfg.DeliverPolicy, cfg.OptStartSeq = existing.Config.DeliverPolicy, existing.Config.OptStartSeq
	default:
	}
	cons, err := s.CreateOrUpdateConsumer(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("mq: 在 %s 上创建或更新 durable %s: %w", streamName, c.spec.Durable, err)
	}
	return cons, nil
}

// checkGap 判定 durable 是否有缺口（将新建，或未消费的消息已被 stream 删除），有缺口时调用 OnGap。
// 先查询 durable 再读取 stream 的当前状态，FirstSeq 不会早于确认位置的读取时刻，缺口不会被漏判。
//
// durable 不存在时，在回调之前读取 stream 的 LastSeq，返回 startSeq = LastSeq + 1 作为新建时的投递起点
// （见 ensure）；durable 已存在时返回其配置 existing（startSeq 为 0）。
func (c *Consumer) checkGap(ctx context.Context, s jetstream.Stream,
) (startSeq uint64, existing *jetstream.ConsumerInfo, err error) {
	streamName := s.CachedInfo().Config.Name
	cons, err := s.Consumer(ctx, c.spec.Durable)
	notFound := errors.Is(err, jetstream.ErrConsumerNotFound)
	if err != nil && !notFound {
		return 0, nil, fmt.Errorf("mq: 查询 %s 上的 durable %s: %w", streamName, c.spec.Durable, err)
	}
	info, err := s.Info(ctx)
	if err != nil {
		return 0, nil, fmt.Errorf("mq: 查询 stream %s 的状态: %w", streamName, err)
	}
	level, reason := slog.LevelInfo, "durable 不存在，将新建"
	if notFound {
		startSeq = info.State.LastSeq + 1
	} else {
		existing = cons.CachedInfo()
		reason, err = c.gapReason(ctx, &info.State, existing.AckFloor.Stream)
		if err != nil {
			return 0, nil, fmt.Errorf("mq: 查询 %s 上 durable %s 的覆盖时刻: %w", streamName, c.spec.Durable, err)
		}
		if reason == "" {
			return 0, existing, nil
		}
		level = slog.LevelWarn
	}
	c.logger.Log(ctx, level, "durable 存在缺口，执行缺口回调", "stream", streamName, "reason", reason)
	if err = c.spec.OnGap(ctx); err != nil {
		return 0, nil, fmt.Errorf("mq: %s 上 durable %s 的缺口回调: %w", streamName, c.spec.Durable, err)
	}
	return startSeq, existing, nil
}

// gapReason 判定已存在的 durable 是否可能遗漏事件，返回空串表示没有缺口。
// AckFloor 也会随未确认消息过期而前移，故启用覆盖时刻后仅以保留边界判断。
func (c *Consumer) gapReason(ctx context.Context, state *jetstream.StreamState, ackFloor uint64) (string, error) {
	if state.FirstSeq <= 1 {
		return "", nil
	}
	if c.spec.CoveredUntil == nil {
		if ackFloor >= state.FirstSeq-1 {
			return "", nil
		}
		return fmt.Sprintf("未消费的消息已被删除（AckFloor.Stream = %d，FirstSeq = %d）", ackFloor, state.FirstSeq), nil
	}
	covered, err := c.spec.CoveredUntil(ctx)
	if err != nil {
		return "", err
	}
	retained := state.FirstTime
	if state.Msgs == 0 {
		retained = state.LastTime
	}
	if !retained.IsZero() && !retained.After(covered) {
		return "", nil
	}
	return fmt.Sprintf("已删除消息可能尚未覆盖（保留边界 R = %s，覆盖时刻 w = %s）",
		retained.UTC().Format(time.RFC3339Nano), covered.UTC().Format(time.RFC3339Nano)), nil
}

// consume 拉取一个 stream 的消息并分发给 Concurrency 个处理协程，ctx 取消后停止拉取并交还未处理的消息。
func (c *Consumer) consume(ctx context.Context, streamName string, cons jetstream.Consumer) error {
	q := newMsgQueue(c.spec.MaxBatch)
	c.mu.Lock()
	q.setPaused(c.paused)
	c.queues[q] = struct{}{}
	c.mu.Unlock()
	// 处理在独立的 ctx 中进行：退出时不打断已开始的处理（由 HandlerTimeout 约束）。
	base := context.WithoutCancel(ctx)
	var workers sync.WaitGroup
	for range c.spec.Concurrency {
		workers.Go(func() {
			for {
				items := q.pop(ctx, c.conn.clock, c.spec.MaxWait)
				if items == nil {
					return
				}
				if c.spec.BatchHandler == nil {
					c.process(base, q, items[0])
				} else {
					c.processBatch(base, q, items)
				}
				clear(items)
			}
		})
	}
	kctx, kcancel := context.WithCancel(base)
	var keeper sync.WaitGroup
	keeper.Go(func() { c.keepAlive(kctx, q) })
	loopErr := c.fetchLoop(ctx, cons, q)
	for _, it := range q.close() {
		c.handBack(it.msg)
	}
	c.mu.Lock()
	delete(c.queues, q)
	c.mu.Unlock()
	kcancel()
	keeper.Wait()
	workers.Wait()
	if loopErr != nil {
		return fmt.Errorf("拉取 %s: %w", streamName, loopErr)
	}
	return nil
}

// fetchLoop 循环拉取。暂停时允许本次拉取结束，已经发起的请求不会被取消。
func (c *Consumer) fetchLoop(ctx context.Context, cons jetstream.Consumer, q *msgQueue) error {
	for q.waitFetch(ctx) {
		fctx, cancel := context.WithTimeout(ctx, pullExpires)
		err := c.fetchOnce(fctx, cons, q)
		cancel()
		select {
		case <-ctx.Done():
			return nil // 正在退出：拉取被取消属于正常结束
		default:
		}
		if err == nil {
			continue
		}
		if fatal := c.fatalFetchError(ctx, cons, err); fatal != nil {
			return fatal
		}
		c.logger.WarnContext(ctx, "拉取消息出现暂时性错误", log.Err(err))
		select {
		case <-c.conn.clock.After(fetchErrorWait):
		case <-ctx.Done():
		}
	}
	return nil
}

// fetchOnce 发起一次拉取，把收到的消息立即放入处理队列；队列已关闭（正在退出）时交还消息。
// 拉取请求到期（没有更多消息）不视为错误。
func (c *Consumer) fetchOnce(ctx context.Context, cons jetstream.Consumer, q *msgQueue) error {
	batch, err := cons.Fetch(c.spec.BatchSize, jetstream.FetchContext(ctx))
	if err != nil {
		return err
	}
	for m := range batch.Messages() {
		if !q.push(m) {
			c.handBack(m)
		}
	}
	if err := batch.Error(); err != nil && !errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// fatalFetchError 判断拉取错误是否不可恢复（durable 或 stream 已被删除）：是则返回需要上报的错误。
func (c *Consumer) fatalFetchError(ctx context.Context, cons jetstream.Consumer, err error) error {
	if errors.Is(err, jetstream.ErrConsumerDeleted) {
		return err
	}
	if !errors.Is(err, nats.ErrNoResponders) {
		return nil
	}
	// durable 不存在时拉取请求没有应答方：向服务端确认 durable 是否仍然存在。
	ictx, cancel := context.WithTimeout(ctx, settleTimeout)
	defer cancel()
	if _, ierr := cons.Info(ictx); errors.Is(ierr, jetstream.ErrConsumerNotFound) ||
		errors.Is(ierr, jetstream.ErrStreamNotFound) {
		return ierr
	}
	return nil
}

// keepAlive 定期对已拉取、尚未开始处理的消息调用 InProgress，使排队时间不计入 AckWait（MQ-48）。
func (c *Consumer) keepAlive(ctx context.Context, q *msgQueue) {
	t := c.conn.clock.NewTicker(c.heartbeat())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
		for _, m := range q.waiting() {
			if err := m.InProgress(); err != nil {
				c.logger.DebugContext(ctx, "排队消息续期失败", log.Err(err))
			}
		}
	}
}

// heartbeat 保证排队消息每个 AckWait 至少续期三次，且一个续期间隔加处理时限仍小于 AckWait。
func (c *Consumer) heartbeat() time.Duration {
	return max(min((c.spec.AckWait-c.spec.HandlerTimeout)/2, c.spec.AckWait/3), time.Nanosecond)
}

// handBack 在退出过程中把已拉取、未开始处理的消息 Nak 交还给其他实例。
func (c *Consumer) handBack(msg jetstream.Msg) {
	if err := msg.Nak(); err != nil {
		c.logger.Warn("退出时交还消息失败，重投结果未知", log.Err(err))
	}
	c.conn.metrics.handled.WithLabelValues(c.spec.Durable, ResultNak).Inc()
}

// delivery 解析本次投递。Hold 后交还的是同一次投递，不重复累计重投与重放。
func (c *Consumer) delivery(it *queued) *Delivery {
	msg := it.msg
	meta, err := msg.Metadata()
	if err != nil {
		c.logger.Error("消息缺少 JetStream 元数据", log.Err(err))
		return nil
	}
	d := &Delivery{
		Subject: msg.Subject(), Header: msg.Headers(), Data: msg.Data(),
		msg: msg, meta: meta, service: c.spec.Service,
	}
	if !it.held {
		if d.NumDelivered() > 1 {
			c.conn.metrics.redelivered.WithLabelValues(c.spec.Durable).Inc()
		} else if _, replay := d.Header[HeaderReplay]; replay {
			c.conn.metrics.replayed.WithLabelValues(c.spec.Durable).Inc()
		}
	}
	return d
}

// process 处理单条消息：续接追踪、注入身份、去重、调用 handler、按结果确认。
func (c *Consumer) process(ctx context.Context, q *msgQueue, it *queued) {
	d := c.delivery(it)
	if d == nil {
		return
	}
	ctx = d.Context(ctx)
	ctx, span := c.conn.tracer.Start(ctx, "process "+c.spec.Durable,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.destination.name", d.Subject),
			attribute.String("messaging.consumer.group.name", c.spec.Durable),
			attribute.String("messaging.message.id", d.ID()),
			attribute.Int64("messaging.message.delivery_count", int64(min(d.NumDelivered(), 1<<62))),
		))
	defer span.End()
	start := c.conn.clock.Now()
	herr := c.handle(ctx, d)
	metrics.ObserveCtx(ctx, c.conn.metrics.handlerSeconds.WithLabelValues(c.spec.Durable),
		c.conn.clock.Since(start).Seconds())
	if isHold(herr) && c.retain(ctx, q, []*queued{it}) {
		span.SetAttributes(attribute.String("messaging.result", "hold"))
		return
	}
	result := c.finish(ctx, c.decide(ctx, d, herr))
	span.SetAttributes(attribute.String("messaging.result", result))
	if herr != nil && !errors.Is(herr, ErrSkip) && !errors.Is(herr, errDuplicate) {
		span.RecordError(herr)
		span.SetStatus(codes.Error, result)
	}
}

func servicePrincipal(service string) *principal.Principal {
	return &principal.Principal{Type: principal.TypeService, ID: "system:" + service, Name: service}
}

// Context 根据消息头续接追踪，设置当前投递的租户、系统主体和日志字段（MQ-52）。
// 批量处理时以批次 ctx 为父上下文逐条调用，保留批次时限，避免混用不同消息的租户。
func (d *Delivery) Context(ctx context.Context) context.Context {
	return MessageContext(ctx, d.service, &d.Message)
}

// MessageContext 与 Delivery.Context 相同，供逐条处理帧内记录的读者使用。service 为处理方的服务名。
func MessageContext(ctx context.Context, service string, m *Message) context.Context {
	ctx = ExtractTrace(ctx, m.Header)
	p := servicePrincipal(service)
	attrs := []slog.Attr{slog.String("mid", m.ID())}
	if t := m.Tenant(); t != uuid.Nil {
		p.TenantID = t.String()
		attrs = append(attrs, slog.String(log.KeyTenantID, p.TenantID))
	}
	return log.WithFields(principal.WithPrincipal(ctx, p), attrs...)
}

// handle 执行 inbox 去重与 handler，返回 handler 的结果。
func (c *Consumer) handle(ctx context.Context, d *Delivery) error {
	dedup := c.spec.Dedup
	if dedup == nil || d.ID() == "" {
		return c.invokeWithTimeout(ctx, d)
	}
	key := c.spec.Durable + ":" + d.ID()
	if err := c.acquire(ctx, d, key); err != nil {
		return err
	}
	herr := c.invokeWithTimeout(ctx, d)
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	if herr == nil || (!isHold(herr) && errors.Is(herr, ErrSkip)) {
		if err := dedup.Complete(sctx, key, c.spec.DedupTTL); err != nil {
			c.logger.WarnContext(ctx, "inbox 登记失败，重投时可能重复处理", log.Err(err))
		}
	} else if err := dedup.Release(sctx, key); err != nil {
		// 租约仍在：重投时判定为「处理中」并按剩余租期延迟，租约到期后再次处理，不会丢消息。
		c.logger.WarnContext(ctx, "inbox 释放失败，将在租期到期后释放", log.Err(err))
	}
	return herr
}

// acquire 在 inbox 中登记「处理中」。返回 nil 表示应执行 handler（已取得租约，或去重存储不可用而跳过去重）；
// 否则返回交给 settle 的结果：errDuplicate（已处理完成）或 Retry（处理中、存储暂不可用）。
func (c *Consumer) acquire(ctx context.Context, d *Delivery, key string) error {
	// 以 HandlerTimeout 为租期登记「处理中」：进程崩溃时租期先于重投（AckWait）到期，不会误判。
	acquired, inProgress, err := c.spec.Dedup.Acquire(ctx, key, c.spec.HandlerTimeout)
	lastTry := c.spec.exhausted(d.NumDelivered())
	if err == nil && !acquired && inProgress > 0 && lastTry {
		acquired, inProgress, err = c.awaitLease(ctx, d, key, inProgress)
	}
	switch {
	case err != nil:
		if !c.spec.DedupFailOpen && !lastTry {
			// 存储故障不是 handler 的错误：退避重投等待恢复；最后一次投递时跳过去重处理，不会因此进入 DLQ。
			return Retry(fmt.Errorf("mq: inbox 去重: %w", err), c.spec.Retry.Delay(d.NumDelivered()))
		}
		c.logger.WarnContext(ctx, "inbox 去重存储不可用，跳过去重直接处理（依赖下游幂等）", log.Err(err))
		return nil
	case acquired:
		return nil
	case inProgress > 0:
		// 同一消息正在别处处理：等租约到期后再投递；若那次处理失败，本消息仍可再次处理，不会丢失。
		// 租约不会长于 HandlerTimeout，延迟以此为上限，防止异常的剩余租期使消息长时间占用在途名额。
		return Retry(errDedupBusy, min(inProgress, c.spec.HandlerTimeout)+c.spec.Retry.Delay(1))
	default:
		return errDuplicate
	}
}

// awaitLease 用于最后一次投递命中「处理中」的情形：此时再 Nak 服务端也不会再投递，直接按 MaxDeliver 转入 DLQ
// 又可能误报（另一处理方可能正在成功处理）。因此在本地等待租约结束（至多 HandlerTimeout）后再登记一次：
// 另一方已完成则按重复确认，已释放或租约过期则由本次处理，仍在处理中才按 MaxDeliver 转入 DLQ。
// 等待前消息最后一次续期距今不超过续期间隔，等待至多 HandlerTimeout，合计小于 AckWait；
// 等待结束后再调用 InProgress 重置 AckWait，为随后的处理留出完整的 HandlerTimeout。
func (c *Consumer) awaitLease(ctx context.Context, d *Delivery, key string, remaining time.Duration,
) (bool, time.Duration, error) {
	// 处理协程的 ctx 不随退出取消（见 consume），这里与 handler 一样只受 HandlerTimeout 约束。
	<-c.conn.clock.After(min(remaining, c.spec.HandlerTimeout) + leaseWaitMargin)
	if err := d.InProgress(); err != nil {
		c.logger.WarnContext(ctx, "等待租约后续期失败", log.Err(err))
	}
	return c.spec.Dedup.Acquire(ctx, key, c.spec.HandlerTimeout)
}

// invokeWithTimeout 在 HandlerTimeout 内调用 handler。
func (c *Consumer) invokeWithTimeout(ctx context.Context, d *Delivery) error {
	hctx, cancel := context.WithTimeout(ctx, c.spec.HandlerTimeout)
	defer cancel()
	return c.invoke(hctx, d)
}

// invoke 调用 handler 并把 panic 转为普通错误（按暂时性错误重试）。
func (c *Consumer) invoke(ctx context.Context, d *Delivery) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("mq: handler panic: %v", r)
		}
	}()
	return c.spec.Handler(ctx, d)
}

func (c *Consumer) ack(ctx context.Context, d *Delivery) {
	if err := d.msg.Ack(); err != nil {
		c.logger.WarnContext(ctx, "Ack 失败，确认结果未知", "stream", d.Stream(),
			"seq", d.Sequence(), "delivered", d.NumDelivered(), log.Err(err))
	}
}

func (c *Consumer) nak(ctx context.Context, d *Delivery, delay time.Duration) {
	if err := d.msg.NakWithDelay(delay); err != nil {
		c.logger.WarnContext(ctx, "Nak 失败，重投结果未知", "stream", d.Stream(),
			"seq", d.Sequence(), "delivered", d.NumDelivered(), log.Err(err))
	}
}

// deadLetter 把消息写入 DLQ 后 Term。投递次数耗尽后的 Nak 不能保证再次收到消息。
func (c *Consumer) deadLetter(ctx context.Context, d *Delivery, class string, cause error) string {
	reason := dlqReason(class, cause)
	if c.spec.DisableDLQ {
		c.logger.ErrorContext(ctx, "消息无法处理，申请终止（未启用 DLQ）", "reason", reason, log.Err(cause))
		if err := d.msg.TermWithReason(reason); err != nil {
			c.logger.WarnContext(ctx, "Term 失败，终止结果未知", "stream", d.Stream(),
				"seq", d.Sequence(), "delivered", d.NumDelivered(), log.Err(err))
		}
		return ResultTerm
	}
	raw := &jetstream.RawStreamMsg{Subject: d.Subject, Sequence: d.Sequence(), Header: d.Header, Data: d.Data}
	dup, err := c.publishDLQ(ctx, d.Stream(), raw, d.NumDelivered(), class, reason)
	if err != nil {
		if c.spec.exhausted(d.NumDelivered()) {
			c.unconfirmedDLQ(ctx, d.Stream(), d.Sequence(), d.NumDelivered(), dlqStageDelivery, err)
		} else {
			c.logger.ErrorContext(ctx, "写入 DLQ 失败，申请重投", "stream", d.Stream(),
				"seq", d.Sequence(), "delivered", d.NumDelivered(), "reason", reason, log.Err(err))
		}
		c.nak(ctx, d, c.spec.Retry.Delay(d.NumDelivered()))
		return ResultNak
	}
	c.notifyDeadLetter(ctx, class)
	if err := d.msg.TermWithReason(reason); err != nil {
		c.logger.WarnContext(ctx, "已转入 DLQ 但 Term 失败，终止结果未知", "stream", d.Stream(),
			"seq", d.Sequence(), "delivered", d.NumDelivered(), log.Err(err))
	}
	if dup {
		// 已由通告补转或上一次投递转入 DLQ：仍已触发回调（至少一次），本次只终止消息、不重复计数。
		c.logger.InfoContext(ctx, "消息此前已转入 DLQ", "reason", reason, "delivered", d.NumDelivered())
		return ResultTerm
	}
	c.logger.ErrorContext(ctx, "消息已转入 DLQ", "reason", reason, "delivered", d.NumDelivered(),
		"type", d.Type(), log.Err(cause))
	return ResultDLQ
}

// unconfirmedDLQ 只报告未取得确认的尝试。即使补转也失败，原写仍可能已成功而回执丢失。
func (c *Consumer) unconfirmedDLQ(ctx context.Context, stream string, seq, delivered uint64, stage string, err error) {
	c.conn.metrics.dlqUnconfirmed.WithLabelValues(c.spec.Service, stage).Inc()
	c.logger.ErrorContext(ctx, "已达投递上限，未确认转入 DLQ，须按源序号对账",
		"svc", c.spec.Service, "stream", stream, "seq", seq, "delivered", delivered, "stage", stage, log.Err(err))
}

// notifyDeadLetter 在消息写入 DLQ 成功（含命中去重窗口）后调用 OnDeadLetter（未配置时无操作）。
func (c *Consumer) notifyDeadLetter(ctx context.Context, class string) {
	if c.spec.OnDeadLetter != nil {
		c.spec.OnDeadLetter(ctx, class)
	}
}

// publishDLQ 保留消息体和原始事件头，目标 subject 与来源由本消费者确定，追加 Iot-Dlq-* 头（MQ-58）。
// 返回的 duplicate 为 true 表示该消息此前已转入 DLQ（命中去重窗口），本次未重复写入，也不计入 DLQ 指标。
func (c *Consumer) publishDLQ(ctx context.Context, stream string, raw *jetstream.RawStreamMsg,
	delivered uint64, class, reason string,
) (duplicate bool, err error) {
	h := make(nats.Header, len(raw.Header)+8)
	for k, v := range raw.Header {
		// 原流的发布前置条件、过期与调度选项不能作用于死信流。
		if strings.HasPrefix(k, "Nats-Expected-") || strings.HasPrefix(k, jetstream.ScheduleHeader) ||
			k == jetstream.MsgTTLHeader || k == jetstream.MsgRollup {
			continue
		}
		h[k] = append([]string(nil), v...)
	}
	set(h, HeaderMsgID, "dlq-"+stream+"-"+strconv.FormatUint(raw.Sequence, 10)+"-"+c.spec.Durable)
	set(h, jetstream.ExpectedStreamHeader, StreamDLQ)
	set(h, HeaderDLQStream, stream)
	set(h, HeaderDLQConsumer, c.spec.Durable)
	set(h, HeaderDLQSubject, raw.Subject)
	set(h, HeaderDLQSequence, strconv.FormatUint(raw.Sequence, 10))
	set(h, HeaderDLQDelivered, strconv.FormatUint(delivered, 10))
	set(h, HeaderDLQReason, reason)
	set(h, HeaderDLQTime, c.conn.clock.Now().UTC().Format(TimeLayout))
	msg := &nats.Msg{Subject: DLQSubject(c.spec.Service, c.spec.Durable), Header: h, Data: raw.Data}
	// 原事件即使缺少必填头也要隔离，不能补造租户、mid 或来源。外部发布仍须通过 checkMsg。
	// 批量收尾和通告已各自限定整段操作的时限，单条处理也要在续期后的 AckWait 内结束。
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, min(settleTimeout, c.spec.AckWait/2))
		defer cancel()
	}
	ack, err := c.pub.publishMsg(ctx, msg)
	if err != nil {
		return false, err
	}
	if ack.Duplicate {
		return true, nil
	}
	c.conn.metrics.dlq.WithLabelValues(c.spec.Service, c.spec.Durable, class).Inc()
	return false, nil
}

// maxDeliveriesAdvisory 是 $JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES 通告的消息体。
type maxDeliveriesAdvisory struct {
	Stream     string `json:"stream"`
	Consumer   string `json:"consumer"`
	StreamSeq  uint64 `json:"stream_seq"`
	Deliveries uint64 `json:"deliveries"`
}

// subscribeAdvisories 以队列组订阅各 stream 的 MAX_DELIVERIES 通告：多实例时每条通告只处理一次（MQ-50）。
func (c *Consumer) subscribeAdvisories() ([]*nats.Subscription, error) {
	subs := make([]*nats.Subscription, 0, len(c.spec.Streams))
	for _, s := range c.spec.Streams {
		subject := "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + s + "." + c.spec.Durable
		sub, err := c.conn.nc.QueueSubscribe(subject, c.spec.Durable+"-advisory", c.onAdvisory)
		if err != nil {
			for _, prev := range subs {
				_ = prev.Unsubscribe() // 回滚已建立的订阅
			}
			return nil, fmt.Errorf("mq: 订阅 MAX_DELIVERIES 通告: %w", err)
		}
		subs = append(subs, sub)
	}
	return subs, nil
}

// onAdvisory 按序号取回超过 MaxDeliver 而未能转入 DLQ 的消息（进程崩溃、处理超过 AckWait 等）并补转。
func (c *Consumer) onAdvisory(m *nats.Msg) {
	var adv maxDeliveriesAdvisory
	if err := json.Unmarshal(m.Data, &adv); err != nil {
		c.logger.Error("解析 MAX_DELIVERIES 通告失败", log.Err(err))
		return
	}
	if adv.Consumer != c.spec.Durable || adv.StreamSeq == 0 || adv.Deliveries == 0 {
		c.logger.Error("MAX_DELIVERIES 通告与本消费者不符或缺少投递信息")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	c.mu.Lock()
	s := c.stream[adv.Stream]
	c.mu.Unlock()
	if s == nil {
		return
	}
	raw, err := s.GetMsg(ctx, adv.StreamSeq)
	if err != nil {
		c.unconfirmedDLQ(ctx, adv.Stream, adv.StreamSeq, adv.Deliveries, dlqStageAdvisoryRead, err)
		return
	}
	dup, err := c.publishDLQ(ctx, adv.Stream, raw, adv.Deliveries, DLQReasonAdvisory, DLQReasonAdvisory)
	if err != nil {
		c.unconfirmedDLQ(ctx, adv.Stream, adv.StreamSeq, adv.Deliveries, dlqStageAdvisoryPublish, err)
		return
	}
	c.notifyDeadLetter(ctx, DLQReasonAdvisory)
	if dup {
		return // 处理协程或先前的通告已把该消息转入 DLQ：仍已触发回调（至少一次），不重复计数
	}
	c.conn.metrics.handled.WithLabelValues(c.spec.Durable, ResultDLQ).Inc()
	c.logger.ErrorContext(ctx, "超过 MaxDeliver 的消息已补转 DLQ", "stream", adv.Stream, "seq", adv.StreamSeq)
}

// refreshMetrics 定期刷新各 stream 上 durable 的积压与在途数（KEDA 扩缩与告警依据）。
// 若服务端明确告知 durable 或流已删除，暂停拉取期间也要通知 Run 退出。
func (c *Consumer) refreshMetrics(ctx context.Context, consumers map[string]jetstream.Consumer) error {
	t := c.conn.clock.NewTicker(c.spec.MetricsInterval)
	defer t.Stop()
	for {
		for name, cons := range consumers {
			info, err := cons.Info(ctx)
			if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) {
				return fmt.Errorf("查询 %s 上的 durable: %w", name, err)
			}
			if err != nil {
				continue // 暂时性错误：下个周期再试
			}
			c.conn.metrics.pending.WithLabelValues(name, c.spec.Durable).Set(float64(info.NumPending))
			c.conn.metrics.ackPending.WithLabelValues(name, c.spec.Durable).Set(float64(info.NumAckPending))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C():
		}
	}
}
