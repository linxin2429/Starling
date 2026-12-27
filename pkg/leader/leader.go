// Package leader 基于 NATS KV 实现租约选主（设计文档 §5.6，MQ-39）。
//
// 算法：
//
//   - 租约 bucket 的 TTL 即租约时长，并开启 LimitMarkerTTL：租约过期时服务端写入删除标记，watch 可立即感知；
//   - 竞选：kv.Create(key, identity)，键不存在（或最后一次操作为删除 / 过期标记）时成功，返回的 revision 即 fencing token；
//   - 续约：每 TTL/3 执行 kv.Update(key, identity, lastRevision)，单次续约超时为 TTL/3；
//     任一次续约失败即失去 leadership，取消 onElected 的 ctx 并等待其返回，然后重新竞选；
//     因此旧 leader 最晚在最后一次成功续约后 2/3·TTL 内判定失主并取消 onElected 的 ctx，早于租约过期；
//     onElected 必须及时响应 ctx 取消，并在每个有副作用的批次前调用 FencingToken 校验租约（MQ-39）；
//   - 等待：watch 键的变化（删除、过期标记），并以 TTL/3 定时兜底重试；
//   - 取消：对在途的竞选或续约再等待至多 TTL/3，取得最新 revision 后才让出；
//   - 让出：退出时 kv.Delete(key, LastRevision(revision))，只删除自己持有的租约，其他实例立即接任。
//
// revision 是 bucket 底层 stream 的序号，全局单调递增：新 leader 的 fencing token 一定大于旧 leader 的。
package leader

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// 默认配置。
const (
	DefaultBucket = "iot_leader"
	DefaultTTL    = 15 * time.Second
	// MinTTL 是允许的最小租约时长（过短会因网络抖动频繁切主）。
	MinTTL = time.Second
)

// ErrNotLeader 表示当前实例不是 leader（或租约已被他人接管）。
var ErrNotLeader = errors.New("leader: 当前实例不是 leader")

// Config 是选主配置。
type Config struct {
	// Bucket 为租约 KV bucket 名，默认 iot_leader；同一 bucket 内的选举共用同一 TTL。
	Bucket string `koanf:"bucket"`
	// TTL 为租约时长，默认 15s。
	TTL time.Duration `koanf:"ttl"`
	// Replicas 为 bucket 副本数（生产 3），默认 1。
	Replicas int `koanf:"replicas"`
}

func (c Config) withDefaults() Config {
	if c.Bucket == "" {
		c.Bucket = DefaultBucket
	}
	if c.TTL == 0 {
		c.TTL = DefaultTTL
	}
	if c.Replicas <= 0 {
		c.Replicas = 1
	}
	return c
}

// Validate 校验配置。
func (c Config) Validate() error {
	c = c.withDefaults()
	if c.TTL < MinTTL {
		return fmt.Errorf("leader.ttl 不能小于 %s，实际为 %s", MinTTL, c.TTL)
	}
	return nil
}

// Metrics 是选主指标。同一 Registry 重复创建时复用已有收集器。
type Metrics struct {
	isLeader    *prometheus.GaugeVec
	transitions *prometheus.CounterVec
}

// NewMetrics 创建并注册选主指标；reg 为 nil 时只创建不注册。
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		isLeader: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "leader", Name: "is_leader",
			Help: "本实例是否为该选举的 leader（1 / 0）。",
		}, []string{"election"}),
		transitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "leader", Name: "transitions_total",
			Help: "leadership 变化次数（elected / lost / resigned）。",
		}, []string{"election", "event"}),
	}
	if reg != nil {
		m.isLeader = register(reg, m.isLeader)
		m.transitions = register(reg, m.transitions)
	}
	return m
}

func register[T prometheus.Collector](reg prometheus.Registerer, c T) T {
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(T); ok {
				return existing
			}
		}
		panic(err) // 同名不同类型属于编程错误，与 MustRegister 一致
	}
	return c
}

// Option 定制 Elector。
type Option func(*Elector)

// WithLogger 指定日志器。
func WithLogger(l *slog.Logger) Option { return func(e *Elector) { e.logger = l } }

// WithClock 注入时钟（测试用）。
func WithClock(c clock.Clock) Option { return func(e *Elector) { e.clock = c } }

// WithMetrics 指定指标集合（多个 Elector 共用一份）。
func WithMetrics(m *Metrics) Option { return func(e *Elector) { e.metrics = m } }

// Elector 是一个选举（bucket 内的一个键）的参与者。Run 只能调用一次。
type Elector struct {
	kv       jetstream.KeyValue
	key      string
	identity string
	ttl      time.Duration
	logger   *slog.Logger
	clock    clock.Clock
	metrics  *Metrics

	mu       sync.Mutex
	revision uint64 // 0 表示不是 leader
}

// New 创建选举参与者：确保租约 bucket 存在（不存在时创建；已存在但 TTL 不一致时报错）。
// key 为选举名（如 outbox.device，只允许 [-/_=.a-zA-Z0-9]），identity 为实例标识（如 Pod 名）。
func New(ctx context.Context, js jetstream.JetStream, cfg Config, key, identity string, opts ...Option,
) (*Elector, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	if identity == "" {
		return nil, errors.New("leader: identity 不能为空")
	}
	kv, err := EnsureBucket(ctx, js, cfg)
	if err != nil {
		return nil, err
	}
	e := &Elector{
		kv: kv, key: key, identity: identity, ttl: cfg.TTL,
		logger: slog.Default(), clock: clock.Real(),
	}
	for _, o := range opts {
		o(e)
	}
	if e.metrics == nil {
		e.metrics = NewMetrics(nil)
	}
	e.logger = e.logger.With("election", key, "identity", identity)
	if _, err := kv.Get(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, fmt.Errorf("leader: 选举键 %q 不可用: %w", key, err)
	}
	return e, nil
}

// EnsureBucket 获取或创建租约 bucket（零值字段取默认配置），并校验 TTL 与删除标记设置。
// 供 New 与部署流程（iotctl nats init 预建 bucket）共用，保证两处的 bucket 参数一致。
// 已存在的 bucket 不做修改：TTL 不一致或未开启 LimitMarkerTTL 时返回错误。
func EnsureBucket(ctx context.Context, js jetstream.JetStream, cfg Config) (jetstream.KeyValue, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	kv, err := js.KeyValue(ctx, cfg.Bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:         cfg.Bucket,
			Description:    "pkg/leader 选主租约",
			History:        1,
			TTL:            cfg.TTL,
			LimitMarkerTTL: cfg.TTL,
			Storage:        jetstream.FileStorage,
			Replicas:       cfg.Replicas,
		})
		if errors.Is(err, jetstream.ErrBucketExists) {
			kv, err = js.KeyValue(ctx, cfg.Bucket) // 并发创建：改为获取
		}
	}
	if err != nil {
		return nil, fmt.Errorf("leader: 获取租约 bucket %s: %w", cfg.Bucket, err)
	}
	return checkBucket(ctx, kv, cfg)
}

// VerifyBucket 校验租约 bucket 已存在且 TTL 与删除标记设置符合配置（零值字段取默认配置），不创建也不修改。
// 供部署检查（iotctl nats status）使用。
func VerifyBucket(ctx context.Context, js jetstream.JetStream, cfg Config) (jetstream.KeyValue, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	kv, err := js.KeyValue(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("leader: 获取租约 bucket %s: %w", cfg.Bucket, err)
	}
	return checkBucket(ctx, kv, cfg)
}

// checkBucket 校验 bucket 的 TTL 等于租约时长且开启了 LimitMarkerTTL。
func checkBucket(ctx context.Context, kv jetstream.KeyValue, cfg Config) (jetstream.KeyValue, error) {
	st, err := kv.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("leader: 读取租约 bucket %s 状态: %w", cfg.Bucket, err)
	}
	if st.TTL() != cfg.TTL || st.LimitMarkerTTL() <= 0 {
		return nil, fmt.Errorf("leader: bucket %s 的 TTL 为 %s、LimitMarkerTTL 为 %s，与配置的租约 %s 不一致",
			cfg.Bucket, st.TTL(), st.LimitMarkerTTL(), cfg.TTL)
	}
	return kv, nil
}

// IsLeader 返回本实例当前是否认为自己是 leader（本地状态，不访问服务端）。
func (e *Elector) IsLeader() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.revision != 0
}

// FencingToken 返回当前租约的 revision，并向服务端确认租约仍由本实例持有。
// 每次执行有副作用的批处理前调用：返回错误时必须放弃本批次（MQ-39）。
// 租约每次续约后 revision 都会增大，令牌在全部实例间单调递增。
func (e *Elector) FencingToken(ctx context.Context) (uint64, error) {
	e.mu.Lock()
	rev := e.revision
	e.mu.Unlock()
	if rev == 0 {
		return 0, ErrNotLeader
	}
	entry, err := e.kv.Get(ctx, e.key)
	if err != nil {
		return 0, fmt.Errorf("%w: 读取租约: %w", ErrNotLeader, err)
	}
	// 读取期间可能恰好完成一次续约：与读取前后任一 revision 相同都说明租约仍由本实例持有。
	e.mu.Lock()
	cur := e.revision
	e.mu.Unlock()
	got := entry.Revision()
	if cur == 0 || (got != rev && got != cur) || string(entry.Value()) != e.identity {
		return 0, fmt.Errorf("%w: 租约 revision 为 %d，本实例持有 %d", ErrNotLeader, got, cur)
	}
	return got, nil
}

// Leader 返回当前 leader 的 identity；没有 leader 时返回空串。
func (e *Elector) Leader(ctx context.Context) (string, error) {
	entry, err := e.kv.Get(ctx, e.key)
	if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("leader: 读取租约: %w", err)
	}
	return string(entry.Value()), nil
}

// Run 参与选举，阻塞直到 ctx 取消或 onElected 自行返回：
//
//   - 当选后以新的 ctx 调用 onElected，该 ctx 在失去 leadership 或 Run 退出时取消；onElected 应阻塞到 ctx 取消；
//   - 失去 leadership 后等待 onElected 返回，再重新竞选；
//   - onElected 在 ctx 未取消时自行返回（无论是否出错），Run 让出租约并返回该结果；
//   - ctx 取消时最多再等 TTL/3 取得在途竞选或续约结果，待 onElected 退出后让出租约（如仍持有）并返回 nil。
func (e *Elector) Run(ctx context.Context, onElected func(ctx context.Context) error) error {
	defer e.metrics.isLeader.WithLabelValues(e.key).Set(0)
	w := &waiter{e: e}
	defer w.stop()
	for ctx.Err() == nil {
		rev, err := e.campaign(ctx)
		switch {
		case err == nil:
			if ctx.Err() != nil {
				e.setRevision(rev)
				e.resign(ctx)
				return nil
			}
			// 任期内不读取 watch：先停止，避免续约产生的更新堆积在 watcher 缓冲区中。
			w.stop()
			done, ferr := e.lead(ctx, rev, onElected)
			if done {
				return ferr
			}
			continue // 失去 leadership：立即重新竞选（大概率键仍存在，转入等待）
		case ctx.Err() != nil:
			return nil
		case !errors.Is(err, jetstream.ErrKeyExists):
			e.logger.WarnContext(ctx, "竞选失败，稍后重试", log.Err(err))
		}
		if !w.wait(ctx) {
			return nil
		}
	}
	return nil
}

// campaign 等待在途请求完成，避免服务端已写入租约而调用方因取消丢失 revision。
func (e *Elector) campaign(ctx context.Context) (uint64, error) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.ttl/3)
	defer cancel()
	return e.kv.Create(cctx, e.key, []byte(e.identity))
}

// lead 以 leader 身份运行 onElected 并定期续约。done 为 true 表示 Run 应返回 err。
func (e *Elector) lead(ctx context.Context, rev uint64, onElected func(ctx context.Context) error,
) (done bool, err error) {
	e.setRevision(rev)
	e.metrics.isLeader.WithLabelValues(e.key).Set(1)
	e.metrics.transitions.WithLabelValues(e.key, "elected").Inc()
	e.logger.InfoContext(ctx, "当选 leader", "revision", rev)

	lctx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- onElected(lctx) }()

	ticker := e.clock.NewTicker(e.ttl / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cancel()
			e.awaitStopped(ctx, result)
			e.resign(ctx)
			return true, nil
		case ferr := <-result:
			e.resign(ctx)
			// 在途续约期间取消时，任期函数与 ctx 可能同时就绪。
			if ctx.Err() != nil && errors.Is(ferr, ctx.Err()) {
				return true, nil
			}
			if ferr != nil {
				return true, fmt.Errorf("leader: onElected 返回: %w", ferr)
			}
			return true, nil
		case <-ticker.C():
			if ctx.Err() != nil {
				continue
			}
			if err := e.renew(ctx); err != nil {
				e.lose(ctx, err)
				cancel()
				e.awaitStopped(ctx, result)
				return false, nil
			}
		}
	}
}

// awaitStopped 等待已取消的 onElected 返回；取消之外的错误只记录（leadership 已结束，不再传播）。
func (e *Elector) awaitStopped(ctx context.Context, result <-chan error) {
	if err := <-result; err != nil && !errors.Is(err, context.Canceled) {
		e.logger.WarnContext(ctx, "onElected 在失去 leadership 后返回错误", log.Err(err))
	}
}

// renew 以上一次的 revision 续约；超时为 TTL/3。
func (e *Elector) renew(ctx context.Context) error {
	e.mu.Lock()
	rev := e.revision
	e.mu.Unlock()
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.ttl/3)
	defer cancel()
	next, err := e.kv.Update(rctx, e.key, []byte(e.identity), rev)
	if err != nil {
		return fmt.Errorf("leader: 续约: %w", err)
	}
	e.setRevision(next)
	return nil
}

func (e *Elector) setRevision(rev uint64) {
	e.mu.Lock()
	e.revision = rev
	e.mu.Unlock()
}

// lose 记录失去 leadership。
func (e *Elector) lose(ctx context.Context, cause error) {
	e.setRevision(0)
	e.metrics.isLeader.WithLabelValues(e.key).Set(0)
	e.metrics.transitions.WithLabelValues(e.key, "lost").Inc()
	e.logger.WarnContext(ctx, "失去 leadership", log.Err(cause))
}

// resign 按 revision 删除租约，只删除本实例持有的租约，便于其他实例立即接任。
func (e *Elector) resign(ctx context.Context) {
	e.mu.Lock()
	rev := e.revision
	e.revision = 0
	e.mu.Unlock()
	e.metrics.isLeader.WithLabelValues(e.key).Set(0)
	if rev == 0 {
		return
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.ttl/3)
	defer cancel()
	if err := e.kv.Delete(dctx, e.key, jetstream.LastRevision(rev)); err != nil {
		e.logger.WarnContext(ctx, "让出租约失败，将在租约过期后由其他实例接任", log.Err(err))
		return
	}
	e.metrics.transitions.WithLabelValues(e.key, "resigned").Inc()
	e.logger.InfoContext(ctx, "已让出 leadership", "revision", rev)
}

// waiter 等待下一次竞选机会：键被删除或过期（watch），或定时兜底。
type waiter struct {
	e       *Elector
	watcher jetstream.KeyWatcher
}

// wait 阻塞到可以再次竞选；ctx 取消时返回 false。
func (w *waiter) wait(ctx context.Context) bool {
	if w.watcher == nil {
		// watch 只是加速接任的手段：建立失败（如连接中断）时退化为定时重试。
		if kw, err := w.e.kv.Watch(ctx, w.e.key, jetstream.UpdatesOnly()); err == nil {
			w.watcher = kw
		}
	}
	timer := w.e.clock.NewTimer(w.e.ttl / 3)
	defer timer.Stop()
	var updates <-chan jetstream.KeyValueEntry
	if w.watcher != nil {
		updates = w.watcher.Updates()
	}
	for {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C():
			return true
		case entry, ok := <-updates:
			if !ok {
				w.stop()
				return true
			}
			if entry == nil {
				continue
			}
			if op := entry.Operation(); op == jetstream.KeyValueDelete || op == jetstream.KeyValuePurge {
				return true
			}
		}
	}
}

func (w *waiter) stop() {
	if w.watcher != nil {
		_ = w.watcher.Stop() // 尽力停止，连接关闭时会自动清理
		w.watcher = nil
	}
}
