package mqttspike

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/redis/go-redis/v9"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	iotlog "github.com/dengxinlin/iot-platform/pkg/log"
	"github.com/dengxinlin/iot-platform/pkg/mq"
)

// 服务名（ce-source 为 /iot/connector）与原型使用的 ce-type。
const (
	serviceName        = "connector"
	typeUplink         = "iot.connector.uplink.received.v1"
	typeTakeover       = "iot.connector.session.takeover_requested.v1"
	typeTakeoverResult = "iot.connector.session.takeover_completed.v1"
	typeDownlink       = "iot.connector.downlink.requested.v1"
	typeDeliveryAck    = "iot.connector.downlink.acknowledged.v1"
)

// ErrNodeStopped 表示节点已停止。
var ErrNodeStopped = errors.New("mqttspike: 节点已停止")

// Deps 是节点的依赖。
type Deps struct {
	// Conn 为 NATS 连接（必填）。
	Conn *mq.Conn
	// Redis 为会话注册表所在的 Valkey 客户端（必填）。
	Redis redis.UniversalClient
	// KeyPrefix 为会话注册表 key 前缀，默认 DefaultKeyPrefix；多个测试共用一个 Valkey 时用于隔离。
	KeyPrefix string
	// Logger 为日志器，默认 slog.Default()。
	Logger *slog.Logger
	// Clock 为时钟，默认系统时钟。
	Clock clock.Clock
	// IDs 为 mid 生成器，默认 UUIDv7。
	IDs idgen.Generator
	// OnReceipt 在 QoS1 / QoS2 下行收到设备确认时调用（「已送达」回执），可为 nil；不得阻塞。
	OnReceipt func(Receipt)
}

// Stats 是节点计数器的快照。
type Stats struct {
	// 上行提交。
	Committed      int64 // 已收到 PubAck 的上行条数
	Duplicates     int64 // PubAck 标记为重复（命中 Nats-Msg-Id 去重窗口）的条数
	CommitRetries  int64 // 同一 Nats-Msg-Id 的重试次数
	CommitFailures int64 // 提交超时或失败的条数
	Nacked         int64 // 回 PUBACK / PUBREC 0x83 的条数（MQTT 5）
	Disconnected   int64 // 因提交失败断开的连接数（MQTT 3.1.1）
	Withheld       int64 // 失败策略为 withhold 时未回确认的条数
	AsyncErrors    int64 // 不等待 PubAck 的异步发布失败数（QoS0 与 nowait）
	StalePublishes int64 // 已被取代（正在被踢）的连接上被拒绝的上行数
	// 会话与踢线。
	Superseded    int64 // Lua CAS 写入失败（已有更大 epoch）而拒绝的连接数
	KicksSent     int64 // 向其他节点发送的踢线请求数
	KicksFailed   int64 // 踢线请求失败或超时数
	KicksReceived int64 // 收到的踢线请求数
	Kicked        int64 // 被踢下线（含本地接管）的连接数
	Reconciled    int64 // 由上线复核或周期对账断开 / 清理的会话数
	// 下行。
	Receipts      int64 // 产生的「已送达」回执数
	Collisions    int64 // 检测到入站报文标识符与在途下行冲突的次数
	QuotaRejected int64 // 预检发现设备 Receive Maximum 已用尽而拒绝的下行数（未交给 mochi）
	QuotaStalls   int64 // 预检放行但 mochi 仍暂存（发送配额已泄漏）而撤回的下行数
}

type counters struct {
	committed, duplicates, commitRetries, commitFailures, nacked, disconnected atomic.Int64
	withheld, asyncErrors, stalePublishes                                      atomic.Int64
	superseded, kicksSent, kicksFailed, kicksReceived, kicked, reconciled      atomic.Int64
	receipts, collisions, quotaRejected, quotaStalls                           atomic.Int64
}

// Node 是一个接入节点原型：一个 mochi 实例加上平台钩子。
type Node struct {
	cfg       Config
	conn      *mq.Conn
	pub       *mq.Publisher
	builder   *mq.Builder
	reg       *Registry
	log       *slog.Logger
	clock     clock.Clock
	ids       idgen.Generator
	onReceipt func(Receipt)

	srv  *mqtt.Server
	addr string
	subs []*mq.Subscription

	sessions *sessionTable
	down     *downlinks
	guard    *collisionGuard
	pipes    *pipelines
	stats    counters

	stop     chan struct{}
	stopOnce sync.Once
	lifeMu   sync.RWMutex // 保护 stopped，使 wg.Add 不会与 Close 中的 wg.Wait 并发
	stopped  bool
	wg       sync.WaitGroup
}

// NewNode 校验配置并创建节点（尚未监听）。
func NewNode(cfg Config, deps Deps) (*Node, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if deps.Conn == nil || deps.Redis == nil {
		return nil, fmt.Errorf("%w: Conn 与 Redis 必填", ErrInvalidConfig)
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if deps.Clock == nil {
		deps.Clock = clock.Real()
	}
	if deps.IDs == nil {
		deps.IDs = idgen.V7{}
	}
	n := &Node{
		cfg:       cfg,
		conn:      deps.Conn,
		pub:       mq.NewPublisher(deps.Conn, mq.PublisherOptions{Service: serviceName, IDs: deps.IDs}),
		builder:   mq.NewBuilder(serviceName, deps.Clock, deps.IDs),
		reg:       NewRegistry(deps.Redis, deps.KeyPrefix),
		log:       deps.Logger.With(slog.String("node", cfg.Node)),
		clock:     deps.Clock,
		ids:       deps.IDs,
		onReceipt: deps.OnReceipt,
		sessions:  newSessionTable(),
		down:      newDownlinks(),
		guard:     newCollisionGuard(),
		stop:      make(chan struct{}),
	}
	n.pipes = newPipelines(n)
	return n, nil
}

// Start 启动 MQTT 监听、节点控制与下行订阅，以及周期对账协程。
func (n *Node) Start(ctx context.Context) error {
	caps := mqtt.NewDefaultServerCapabilities()
	caps.RetainAvailable = 0              // 平台不支持 retained 消息（协议规范 2.3 节）
	caps.MaximumSessionExpiryInterval = 0 // 会话不跨连接保持（设计文档 §5.7）
	caps.ReceiveMaximum = n.cfg.ReceiveMaximum
	srv := mqtt.New(&mqtt.Options{
		Capabilities:           caps,
		InlineClient:           true, // 下行经内联客户端发布
		Logger:                 n.log.With(slog.String("component", "mochi")),
		SysTopicResendInterval: sysTopicInterval,
	})
	if err := srv.AddHook(&hook{n: n}, nil); err != nil {
		return fmt.Errorf("mqttspike: 注册钩子: %w", err)
	}
	tcp := listeners.NewTCP(listeners.Config{Type: "tcp", ID: "tcp-" + n.cfg.Node, Address: n.cfg.Addr})
	if err := srv.AddListener(tcp); err != nil {
		return fmt.Errorf("mqttspike: 监听 %s: %w", n.cfg.Addr, err)
	}
	n.srv, n.addr = srv, tcp.Address()
	if err := n.subscribe(ctx); err != nil {
		_ = srv.Close()
		return err
	}
	if err := srv.Serve(); err != nil {
		n.unsubscribe()
		_ = srv.Close()
		return fmt.Errorf("mqttspike: 启动 mochi: %w", err)
	}
	if n.cfg.ReconcileInterval > 0 {
		n.spawn(func() { n.reconcileLoop(ctx) })
	}
	n.log.InfoContext(ctx, "接入节点已启动", slog.String("addr", n.addr), slog.String("commit", string(n.cfg.Commit)))
	return nil
}

func (n *Node) subscribe(ctx context.Context) error {
	ctl, err := n.conn.Subscribe(ctx, mq.NodeControlSubject(n.cfg.Node), mq.SubscribeOptions{}, n.handleControl)
	if err != nil {
		return fmt.Errorf("mqttspike: 订阅节点控制: %w", err)
	}
	down, err := n.conn.Subscribe(ctx, mq.DownSubject(n.cfg.Node), mq.SubscribeOptions{}, n.handleDownlink)
	if err != nil {
		_ = ctl.Unsubscribe()
		return fmt.Errorf("mqttspike: 订阅下行: %w", err)
	}
	n.subs = []*mq.Subscription{ctl, down}
	return nil
}

func (n *Node) unsubscribe() {
	for _, s := range n.subs {
		_ = s.Unsubscribe() // 关闭阶段，连接可能已断开
	}
	n.subs = nil
}

// Addr 返回 MQTT 监听地址（host:port）。
func (n *Node) Addr() string { return n.addr }

// ID 返回节点 ID。
func (n *Node) ID() string { return n.cfg.Node }

// Registry 返回节点使用的会话注册表。
func (n *Node) Registry() *Registry { return n.reg }

// Close 停止接收新连接、断开全部客户端并等待内部协程退出。
func (n *Node) Close(ctx context.Context) error {
	n.stopOnce.Do(func() {
		n.lifeMu.Lock()
		n.stopped = true
		n.lifeMu.Unlock()
		close(n.stop)
		n.unsubscribe()
		if n.srv != nil {
			_ = n.srv.Close() // mochi 的 Close 恒返回 nil
		}
	})
	done := make(chan struct{})
	go func() {
		n.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("mqttspike: 等待节点协程退出: %w", ctx.Err())
	}
}

// Stats 返回计数器快照。
func (n *Node) Stats() Stats {
	c := &n.stats
	return Stats{
		Committed: c.committed.Load(), Duplicates: c.duplicates.Load(), CommitRetries: c.commitRetries.Load(),
		CommitFailures: c.commitFailures.Load(), Nacked: c.nacked.Load(), Disconnected: c.disconnected.Load(),
		Withheld: c.withheld.Load(), AsyncErrors: c.asyncErrors.Load(), StalePublishes: c.stalePublishes.Load(),
		Superseded: c.superseded.Load(), KicksSent: c.kicksSent.Load(), KicksFailed: c.kicksFailed.Load(),
		KicksReceived: c.kicksReceived.Load(), Kicked: c.kicked.Load(), Reconciled: c.reconciled.Load(),
		Receipts: c.receipts.Load(), Collisions: c.collisions.Load(), QuotaRejected: c.quotaRejected.Load(),
		QuotaStalls: c.quotaStalls.Load(),
	}
}

// opContext 返回钩子内单次外部调用（Valkey、NATS 请求）使用的上下文。mochi 的钩子没有 ctx 参数。
func (n *Node) opContext(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// spawn 在节点未停止时启动受节点管理的协程（Close 等待其退出）；节点已停止时返回 false。
func (n *Node) spawn(f func()) bool {
	n.lifeMu.RLock()
	defer n.lifeMu.RUnlock()
	if n.stopped {
		return false
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		f()
	}()
	return true
}

// reconcileLoop 周期执行对账，直到节点停止。
func (n *Node) reconcileLoop(ctx context.Context) {
	t := n.clock.NewTicker(n.cfg.ReconcileInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ctx.Done():
			return
		case <-t.C():
			if err := n.Reconcile(ctx); err != nil {
				n.log.WarnContext(ctx, "会话对账失败", iotlog.Err(err))
			}
		}
	}
}
