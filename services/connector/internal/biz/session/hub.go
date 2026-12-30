package session

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
	"github.com/linxin2429/Starling/services/connector/internal/biz/auth"
	"github.com/linxin2429/Starling/services/connector/internal/biz/connevent"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Registry 定义接入与会话修复所需的跨节点状态操作。每个调用由适配层单独限制时长。
type Registry interface {
	Index(ctx context.Context, node string, keys []biz.Key) error
	Claim(ctx context.Context, s biz.Session, g biz.Generation) (biz.Claim, error)
	Release(ctx context.Context, s biz.Session) error
	Reconcile(ctx context.Context, s biz.Session) (biz.Status, error)
	Mismatches(ctx context.Context, local []biz.Session) ([]biz.Session, error)
	LookupMany(ctx context.Context, keys []biz.Key) ([]biz.Lookup, error)
	Watermark(ctx context.Context, d biz.Device) (biz.Session, bool, error)
	Nodes(ctx context.Context) ([]string, error)
}

// Options 是连接生命周期中所需的非敏感配置。
type Options struct {
	Node                                                                string
	LeaseTTL, KickTimeout, CommitTimeout, ReconcileInterval, RecheckTTL time.Duration
	RecheckRate                                                         int
	DrainRatio                                                          float64
}

// Dependencies 集中列出设备接入侧依赖，各自的生命周期由装配层控制。
type Dependencies struct {
	// Security 的实现只写有界内存，不阻塞连接登记和下线。
	Security interface {
		Open(tenant uuid.UUID, at time.Time)
		Close(tenant uuid.UUID, start, end time.Time, reason biz.Reason)
	}
	Registry              Registry
	Auth                  *auth.Service
	Gate                  *admission.Gate
	Events                *connevent.Events
	Traces                *connevent.Traces
	Uplink                *uplink.Service
	Control               biz.Controller
	Tasks                 *biz.Tasks
	Metrics               *telemetry.Metrics
	Log                   *telemetry.Logger
	Clock                 clock.Clock
	InvalidateTenants     func()
	InvalidateCertificate func(string)
	RefreshCRL            func(string)
	RequestDrain          func()
}

// Hub 只维护一个接入节点的本地会话。节点标识在一次进程生命周期内不可变。
type Hub struct {
	Dependencies
	opts                 Options
	table                *table
	wills                *semaphore.Weighted
	lease, lastReconcile atomic.Pointer[time.Time]
	draining, reaped     atomic.Bool
	active               atomic.Int64
	changed              chan struct{}
	reviews              chan *link
	due                  reviewQueue
	reviewRate           *rate.Limiter
	batches              closeQueue
}

// New 创建空会话表。完成首次续租之前不能登记设备。
func New(opts Options, d Dependencies) *Hub {
	h := &Hub{
		Dependencies: d, opts: opts, table: newTable(), changed: make(chan struct{}, 1),
		wills:      semaphore.NewWeighted(willBudget),
		reviews:    make(chan *link, 2048),
		reviewRate: rate.NewLimiter(rate.Limit(opts.RecheckRate), 1),
	}
	h.lastReconcile.Store(new(d.Clock.Now()))
	return h
}

// Renewed 以发送续约命令之前的时间作为新鲜度起点，避免往返延迟延长准入。
func (h *Hub) Renewed(t time.Time) { h.lease.Store(&t); h.Metrics.LeaseAge.Set(0) }

// Reaped 禁止被回收的旧进程再次登记或对账。
func (h *Hub) Reaped() {
	h.reaped.Store(true)
	h.draining.Store(true)
	h.Events.Reaped()
}

// ValidLease 判断是否仍有权写入会话注册表。
func (h *Hub) ValidLease() bool {
	last := h.lease.Load()
	return last != nil && !h.reaped.Load() && h.Clock.Since(*last) <= h.opts.LeaseTTL
}

// Draining 报告是否停止所有新连接。
func (h *Hub) Draining() bool { return h.draining.Load() }

// Rejected 由协议适配器传入实际写出的协议原因码。
func (h *Hub) Rejected(s biz.Session, result biz.Result, code byte) {
	h.Traces.Rejected(context.Background(), s, result, code)
}

func (h *Hub) finished() {
	h.active.Add(-1)
	select {
	case h.changed <- struct{}{}:
	default:
	}
}
