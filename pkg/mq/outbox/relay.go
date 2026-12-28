package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Relay 默认参数（MQ-41、MQ-42）。
const (
	DefaultBatchSize       = 100
	DefaultPollInterval    = 200 * time.Millisecond
	DefaultMaxIdleInterval = 2 * time.Second
	DefaultPublishTimeout  = 10 * time.Second
	DefaultRetention       = 7 * 24 * time.Hour
	DefaultInboxRetention  = 30 * 24 * time.Hour
	DefaultCleanupInterval = time.Minute
	DefaultCleanupBatch    = 1000
	DefaultStatsInterval   = 15 * time.Second
	DefaultRetryBase       = time.Second
	DefaultRetryMax        = 30 * time.Second
	// maxCleanupRounds 限制单次清理的批次数，避免长时间占用 leader 循环。
	maxCleanupRounds = 100
)

// RelayConfig 是 outbox relay 配置（键 outbox）。
type RelayConfig struct {
	// BatchSize 为每批发布的记录数，默认 100。
	BatchSize int `koanf:"batch_size"`
	// PollInterval 为轮询间隔，默认 200ms；批次满时立即继续，空闲时逐步退避到 MaxIdleInterval。
	PollInterval time.Duration `koanf:"poll_interval"`
	// MaxIdleInterval 为空闲退避上限，默认 2s。
	MaxIdleInterval time.Duration `koanf:"max_idle_interval"`
	// PublishTimeout 为一批消息等待 PubAck 的上限，默认 10s。
	PublishTimeout time.Duration `koanf:"publish_timeout"`
	// Retention 为已发布记录的保留时长，默认 7 天。
	Retention time.Duration `koanf:"retention"`
	// InboxRetention 为 mq_inbox 记录的保留时长，默认 30 天（MQ-35）；为负表示不清理 inbox。
	InboxRetention time.Duration `koanf:"inbox_retention"`
	// CleanupInterval 为清理周期，默认 1 分钟。
	CleanupInterval time.Duration `koanf:"cleanup_interval"`
	// CleanupBatch 为每批删除的记录数，默认 1000。
	CleanupBatch int `koanf:"cleanup_batch"`
	// StatsInterval 为积压指标的刷新周期，默认 15s。
	StatsInterval time.Duration `koanf:"stats_interval"`
	// RetryBase 与 RetryMax 为单条记录发布失败后的重试退避：第 n 次失败后等待 min(RetryBase·2^(n-1), RetryMax)，
	// 默认 1s 与 30s。退避期内的记录不参与拉取，不会阻塞后续记录。
	RetryBase time.Duration `koanf:"retry_base"`
	RetryMax  time.Duration `koanf:"retry_max"`
	// MaxAttempts 大于 0 时，累计失败达到该次数的记录被隔离（dead_at），不再自动重试；默认 0 表示
	// 暂时性错误无限重试（NATS 或 stream 长时间不可用后自动恢复）。永久错误（消息非法、超过大小上限、
	// 消息头损坏）不论该值都立即隔离。被隔离的记录用 Requeue 放回。
	MaxAttempts int `koanf:"max_attempts"`
	// PrioritySubjects 为优先发布的 subject（完整 subject，不含通配符），默认为空。配置后每批先按记录 ID 锁定这些
	// subject 的待发布记录，再用其他记录补满本批，使有时效要求的事件（如 dom.device.device.access_revoked）不被
	// 大量普通记录推迟；它们与其他记录之间的发布顺序因此改变，只适用于消费方按版本合并的事件。
	// 配置后输出 iot_mq_outbox_priority_lag_seconds。
	PrioritySubjects []string `koanf:"priority_subjects"`
}

func (c RelayConfig) withDefaults() RelayConfig {
	def := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	if c.BatchSize <= 0 {
		c.BatchSize = DefaultBatchSize
	}
	if c.CleanupBatch <= 0 {
		c.CleanupBatch = DefaultCleanupBatch
	}
	def(&c.PollInterval, DefaultPollInterval)
	def(&c.MaxIdleInterval, DefaultMaxIdleInterval)
	def(&c.PublishTimeout, DefaultPublishTimeout)
	def(&c.Retention, DefaultRetention)
	def(&c.InboxRetention, DefaultInboxRetention)
	def(&c.CleanupInterval, DefaultCleanupInterval)
	def(&c.StatsInterval, DefaultStatsInterval)
	def(&c.RetryBase, DefaultRetryBase)
	def(&c.RetryMax, DefaultRetryMax)
	return c
}

// Validate 校验配置（零值视为默认值）。
func (c RelayConfig) Validate() error {
	c = c.withDefaults()
	var errs []error
	for name, d := range map[string]time.Duration{
		"poll_interval": c.PollInterval, "max_idle_interval": c.MaxIdleInterval,
		"publish_timeout": c.PublishTimeout, "retention": c.Retention,
		"cleanup_interval": c.CleanupInterval, "stats_interval": c.StatsInterval,
		"retry_base": c.RetryBase, "retry_max": c.RetryMax,
	} {
		if d < 0 {
			errs = append(errs, fmt.Errorf("outbox.%s 不能为负", name))
		}
	}
	if c.MaxIdleInterval < c.PollInterval {
		errs = append(errs, errors.New("outbox.max_idle_interval 不能小于 outbox.poll_interval"))
	}
	if c.RetryMax < c.RetryBase {
		errs = append(errs, errors.New("outbox.retry_max 不能小于 outbox.retry_base"))
	}
	if c.MaxAttempts < 0 {
		errs = append(errs, errors.New("outbox.max_attempts 不能为负"))
	}
	for _, s := range c.PrioritySubjects {
		if err := mq.ValidateSubject(s); err != nil {
			errs = append(errs, fmt.Errorf("outbox.priority_subjects: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Elector 是 Relay 依赖的选主能力，*leader.Elector 满足该接口。
type Elector interface {
	// Run 参与选举，当选后调用 onElected，失去 leadership 时取消其 ctx。
	Run(ctx context.Context, onElected func(ctx context.Context) error) error
	// FencingToken 向服务端确认租约仍由本实例持有。
	FencingToken(ctx context.Context) (uint64, error)
}

// Publisher 是 Relay 依赖的批量发布能力，*mq.Publisher 满足该接口。
type Publisher interface {
	PublishMsgs(ctx context.Context, msgs []*nats.Msg) []mq.PublishResult
}

// RelayOption 定制 Relay。
type RelayOption func(*Relay)

// WithLogger 指定日志器。
func WithLogger(l *slog.Logger) RelayOption { return func(r *Relay) { r.logger = l } }

// WithClock 注入时钟（测试用）。
func WithClock(c clock.Clock) RelayOption { return func(r *Relay) { r.clock = c } }

// WithMetrics 指定指标集合（通常为 conn.Metrics()）。
func WithMetrics(m *mq.Metrics) RelayOption { return func(r *Relay) { r.metrics = m } }

// Relay 是 outbox 发布组件（实现 app.Component）：每个服务运行一个，多实例经选主只有 leader 工作（MQ-39）。
type Relay struct {
	svc     string
	cfg     RelayConfig
	store   store
	pub     Publisher
	elector Elector
	logger  *slog.Logger
	clock   clock.Clock
	metrics *mq.Metrics
	archive *archiveOptions
}

// NewRelay 创建 relay。db 为根连接（通常为 (*db.DB).Gorm()，直连或经会话池）；svc 为服务名（指标标签）；
// elector 通常为 leader.New(..., "outbox."+svc, instanceID)。
func NewRelay(db *gorm.DB, pub Publisher, elector Elector, svc string, cfg RelayConfig,
	opts ...RelayOption,
) (*Relay, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if db == nil || pub == nil || elector == nil || svc == "" {
		return nil, errors.New("outbox: db、pub、elector 与 svc 均不能为空")
	}
	r := &Relay{
		svc: svc, cfg: cfg.withDefaults(), store: pgStore{db: db, priority: cfg.PrioritySubjects},
		pub: pub, elector: elector,
		logger: slog.Default(), clock: clock.Real(),
	}
	for _, o := range opts {
		o(r)
	}
	if err := r.configureArchive(db); err != nil {
		return nil, err
	}
	if r.metrics == nil {
		r.metrics = mq.NewMetrics(nil)
	}
	r.logger = r.logger.With("component", "outbox-relay")
	return r, nil
}

// Name 返回组件名。
func (r *Relay) Name() string { return "outbox-relay" }

// Run 参与选主，当选后持续发布，ctx 取消时让出租约后返回。
func (r *Relay) Run(ctx context.Context) error {
	if err := r.elector.Run(ctx, r.lead); err != nil {
		return fmt.Errorf("outbox: relay: %w", err)
	}
	return nil
}

// lead 是 leader 的工作循环：轮询发布、定期清理与刷新指标，直到 ctx 取消（失去 leadership 或退出）。
func (r *Relay) lead(ctx context.Context) error {
	if r.archive == nil {
		return r.loop(ctx)
	}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return r.loop(ctx) })
	g.Go(func() error { return r.archiveLoop(ctx) })
	return g.Wait()
}

func (r *Relay) loop(ctx context.Context) error {
	defer func() {
		// 不再是 leader：清零本实例的积压指标，避免多实例汇总时重复计算。
		r.metrics.OutboxPending(r.svc).Set(0)
		r.metrics.OutboxLag(r.svc).Set(0)
		r.metrics.OutboxDead(r.svc).Set(0)
		if len(r.cfg.PrioritySubjects) > 0 {
			r.metrics.OutboxPriorityLag(r.svc).Set(0)
		}
	}()
	r.refreshStats(ctx)
	poll := r.clock.NewTimer(0)
	defer poll.Stop()
	cleanup := r.clock.NewTicker(r.cfg.CleanupInterval)
	defer cleanup.Stop()
	stats := r.clock.NewTicker(r.cfg.StatsInterval)
	defer stats.Stop()
	interval := r.cfg.PollInterval
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-cleanup.C():
			r.cleanup(ctx)
		case <-stats.C():
			r.refreshStats(ctx)
		case <-poll.C():
			interval = r.next(interval, r.step(ctx))
			poll.Reset(interval)
		}
	}
}

// stepResult 是一次轮询的结果。
type stepResult int

const (
	stepIdle stepResult = iota
	stepPartial
	stepFull
	stepFailed
)

// next 计算下一次轮询的间隔：批次满时立即继续，有数据时恢复默认间隔，空闲或整批失败时逐步退避。
func (r *Relay) next(cur time.Duration, res stepResult) time.Duration {
	switch res {
	case stepFull:
		return 0
	case stepPartial:
		return r.cfg.PollInterval
	case stepIdle, stepFailed:
		return min(max(cur, r.cfg.PollInterval)*2, r.cfg.MaxIdleInterval)
	default:
		return r.cfg.PollInterval
	}
}

// step 校验租约后发布一批记录。部分记录失败时只对失败的记录退避，不影响轮询节奏；
// 整批（不含被隔离的记录）都失败时多半是 NATS 不可用，轮询也随之退避。
func (r *Relay) step(ctx context.Context) stepResult {
	if _, err := r.elector.FencingToken(ctx); err != nil {
		if ctx.Err() == nil {
			r.logger.WarnContext(ctx, "租约校验失败，跳过本批次", log.Err(err))
		}
		return stepFailed
	}
	retrying := 0
	n, err := r.store.claim(ctx, r.cfg.BatchSize, r.clock.Now, func(recs []record) []outcome {
		out := r.publish(ctx, recs)
		for _, o := range out {
			if o.err != nil && !o.dead {
				retrying++
			}
		}
		return out
	})
	switch {
	case err != nil:
		if ctx.Err() == nil {
			r.logger.ErrorContext(ctx, "发布 outbox 记录失败", log.Err(err))
		}
		return stepFailed
	case n == 0:
		return stepIdle
	case retrying == n:
		return stepFailed
	case n >= r.cfg.BatchSize:
		return stepFull
	default:
		return stepPartial
	}
}

// publish 以记录 ID 作 Nats-Msg-Id 批量发布，返回每条记录的结果（MQ-40）：失败的记录按累计失败次数退避，
// 永久错误或达到 MaxAttempts 的记录被隔离。
func (r *Relay) publish(ctx context.Context, recs []record) []outcome {
	out := make([]outcome, len(recs))
	msgs := make([]*nats.Msg, 0, len(recs))
	idx := make([]int, 0, len(recs))
	for i, rec := range recs {
		out[i].id = rec.id
		if rec.bad != nil {
			out[i].err = rec.bad
			continue
		}
		stream, err := rec.expectedStream()
		if err != nil {
			out[i].err = err
			continue
		}
		h := rec.header
		if h == nil {
			h = nats.Header{}
		}
		h[mq.HeaderMsgID] = []string{rec.id.String()}
		if stream != "" {
			h[jetstream.ExpectedStreamHeader] = []string{stream}
		}
		msgs = append(msgs, &nats.Msg{Subject: rec.subject, Header: h, Data: rec.payload})
		idx = append(idx, i)
	}
	if len(msgs) > 0 {
		pctx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
		results := r.pub.PublishMsgs(pctx, msgs)
		cancel()
		r.checkResults(msgs, idx, results, out)
	}
	now := r.clock.Now()
	for i, rec := range recs {
		if out[i].err != nil {
			r.fail(ctx, rec, &out[i], now)
		}
	}
	return out
}

// expectedStream 在外发前交叉核对租户、路由与不可变业务键。只对 P3 专用
// 工作流设置服务器端目标流断言，兼容其他服务既有的领域和内部事件。
func (rec record) expectedStream() (string, error) {
	var stream, subject, typ string
	switch {
	case strings.HasPrefix(rec.subject, "rule.exec."):
		stream, subject, typ = mq.StreamRuleExec, mq.RuleExecSubject(rec.tenantID), mq.CETypeRuleExecutionRecorded
	case strings.HasPrefix(rec.subject, "notify.") && strings.HasSuffix(rec.subject, ".request"):
		stream = mq.StreamNotify
		subject, typ = mq.NotifySubject(rec.tenantID, "request"), mq.CETypeNotificationRequested
	default:
		return "", nil
	}
	if rec.tenantID == uuid.Nil || rec.subject != subject || rec.id == uuid.Nil {
		return "", fmt.Errorf("%w: 任务缺失租户或路由与业务键不符", errBadRecord)
	}
	for k, want := range map[string]string{
		mq.HeaderTenant: rec.tenantID.String(), mq.HeaderID: rec.id.String(), mq.HeaderType: typ,
	} {
		if len(rec.header[k]) != 1 || rec.header.Get(k) != want {
			return "", fmt.Errorf("%w: 任务信封与记录不符", errBadRecord)
		}
	}
	return stream, nil
}

// checkResults 只认可一一对应的确认。异常的截断或多余回包都保留原件重试。
func (r *Relay) checkResults(msgs []*nats.Msg, idx []int, results []mq.PublishResult, out []outcome) {
	for j, i := range idx {
		if len(results) != len(msgs) {
			out[i].err = errors.New("outbox: 发布结果数与批次数不符")
			continue
		}
		res := results[j]
		want := msgs[j].Header.Get(jetstream.ExpectedStreamHeader)
		if want == mq.StreamRuleExec {
			out[i].sequence = res.Ack.Sequence
		}
		switch {
		case res.Err != nil:
			out[i].err = res.Err
		case want != "" && (res.Ack.Stream != want || res.Ack.Sequence == 0):
			out[i].err = errors.New("outbox: 消息确认缺少目标流或有效序号")
		case res.Ack.Duplicate:
			r.metrics.OutboxRelayed(r.svc, "duplicate").Inc()
		default:
			r.metrics.OutboxRelayed(r.svc, "published").Inc()
		}
	}
}

// fail 为发布失败的记录决定隔离或退避重试，并记录指标与日志。
func (r *Relay) fail(ctx context.Context, rec record, o *outcome, now time.Time) {
	attempts := rec.attempts + 1
	o.dead = permanent(o.err) || (r.cfg.MaxAttempts > 0 && attempts >= r.cfg.MaxAttempts)
	if o.dead {
		r.metrics.OutboxRelayed(r.svc, "dead").Inc()
		r.logger.ErrorContext(ctx, "outbox 记录无法发布，已隔离，需排查后用 outbox.Requeue 放回",
			"id", rec.id.String(), "subject", rec.subject, "attempts", attempts, log.Err(o.err))
		return
	}
	delay := r.retryDelay(attempts)
	o.retryAt = now.Add(delay)
	r.metrics.OutboxRelayed(r.svc, "failed").Inc()
	r.logger.WarnContext(ctx, "outbox 记录发布失败，稍后重试", "id", rec.id.String(),
		"subject", rec.subject, "attempts", attempts, "delay", delay.String(), log.Err(o.err))
}

// retryDelay 返回第 attempts 次失败后的重试间隔：min(RetryBase·2^(attempts-1), RetryMax)。
func (r *Relay) retryDelay(attempts int) time.Duration {
	d := r.cfg.RetryBase
	for i := 1; i < attempts && d < r.cfg.RetryMax; i++ {
		d *= 2
	}
	return min(d, r.cfg.RetryMax)
}

// permanent 判断发布错误是否不可能通过重试恢复：消息非法（subject 或必填头）、超过连接或 stream 的大小上限。
// 「没有 stream 匹配 subject」等错误可能随部署修复，按暂时性错误退避重试。
func permanent(err error) bool {
	var apiErr *jetstream.APIError
	switch {
	case errors.Is(err, mq.ErrInvalidEvent), errors.Is(err, nats.ErrMaxPayload), errors.Is(err, errBadRecord):
		return true
	case errors.As(err, &apiErr):
		return apiErr.ErrorCode == jetstream.JSErrCodeStreamMessageExceedsMaximum
	default:
		return false
	}
}

// cleanup 分批删除已发布超过保留期的 outbox 记录与过期的 inbox 记录（MQ-35、MQ-42）。
func (r *Relay) cleanup(ctx context.Context) {
	now := r.clock.Now()
	r.purge(ctx, "outbox", now.Add(-r.cfg.Retention), r.store.purgeOutbox)
	if r.cfg.InboxRetention > 0 {
		r.purge(ctx, "inbox", now.Add(-r.cfg.InboxRetention), r.store.purgeInbox)
	}
}

func (r *Relay) purge(ctx context.Context, what string, before time.Time,
	fn func(context.Context, time.Time, int) (int64, error),
) {
	var total int64
	for range maxCleanupRounds {
		n, err := fn(ctx, before, r.cfg.CleanupBatch)
		if err != nil {
			if ctx.Err() == nil {
				r.logger.WarnContext(ctx, "清理过期记录失败", "table", what, log.Err(err))
			}
			return
		}
		total += n
		if n < int64(r.cfg.CleanupBatch) || ctx.Err() != nil {
			break
		}
	}
	if total > 0 {
		r.logger.InfoContext(ctx, "已清理过期记录", "table", what, "deleted", total)
	}
}

// refreshStats 刷新积压与延迟指标（MQ-42：延迟超过 60 秒告警）。
func (r *Relay) refreshStats(ctx context.Context) {
	st, err := r.store.stats(ctx)
	if err != nil {
		if ctx.Err() == nil {
			r.logger.WarnContext(ctx, "统计 outbox 积压失败", log.Err(err))
		}
		return
	}
	r.metrics.OutboxPending(r.svc).Set(float64(st.pending))
	r.metrics.OutboxDead(r.svc).Set(float64(st.dead))
	r.metrics.OutboxLag(r.svc).Set(r.age(st.oldest))
	if len(r.cfg.PrioritySubjects) > 0 {
		r.metrics.OutboxPriorityLag(r.svc).Set(r.age(st.priorityOldest))
	}
}

// age 返回自 t 起经过的秒数；t 为零值（没有待发布记录）时为 0。
func (r *Relay) age(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return max(r.clock.Since(t).Seconds(), 0)
}
