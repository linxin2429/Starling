package deviceclient

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/internal/lru"
	"github.com/linxin2429/Starling/pkg/log"
)

// Entry 保存认证上下文的独立副本和本次权威读取的开始时间。调用方不得记录 Context 或持久保存它。
type Entry struct {
	Context  *devicev1.DeviceAuthContext
	LoadTime time.Time
}

// String 避免格式化时隐式调用包含密钥的 proto.String。
func (Entry) String() string { return log.Secret("").String() }

// GoString 避免用 %#v 输出密钥。
func (e Entry) GoString() string { return e.String() }

// LogValue 防止结构化日志递归输出明文密钥。
func (Entry) LogValue() slog.Value { return log.Secret("").LogValue() }

func (e Entry) copyFor(o readOptions) Entry {
	e.Context = proto.CloneOf(e.Context)
	if e.Context != nil && o.withoutSecret {
		e.Context.DeviceSecret = ""
	}
	return e
}

type deviceKey struct{ productKey, deviceName string }

// flightKey 使用长度前缀，不依赖设备名不能包含特定分隔符。
func (k deviceKey) flightKey() string {
	return strconv.Itoa(len(k.productKey)) + ":" + k.productKey + k.deviceName
}

type observation struct {
	id       string
	revision int64
	change   devicev1.DeviceChangedPayload_Change
}

type negativeEntry struct {
	loadTime time.Time
	err      error
}

type authEntry struct {
	Entry
	key       deviceKey
	expiresAt time.Time
	index     int // 到期队列中的位置，删除后为 -1。
	stale     bool
}

// Cache 是按产品标识和设备名索引的认证缓存，需作为 app.Component 启动以主动清除到期密钥并刷新待复核条目。
type Cache struct {
	opts     Options
	resolver Resolver
	initErr  error
	metrics  cacheMetrics
	jitter   func() float64
	flight   singleflight.Group
	rechecks *lru.Cache[deviceKey, struct{}]

	// 同一把锁保护多个 LRU、到期队列和版本判断，网络调用及 OnChange 均在锁外执行。
	mu           sync.Mutex
	entries      *lru.Cache[deviceKey, *authEntry]
	negatives    *lru.Cache[deviceKey, negativeEntry]
	observations *lru.Cache[deviceKey, observation]
	expiries     expiryQueue
	expireWake   chan struct{}
	generation   uint64
	pending      []deviceKey
	refreshWake  chan struct{}
}

var _ app.Component = (*Cache)(nil)

// NewCache 创建认证缓存。零值选项采用默认值，配置与注册错误由 Run 和读取方法返回。
func NewCache(r Resolver, o Options) *Cache {
	o.defaults()
	c := &Cache{
		opts: o, resolver: r, jitter: rand.Float64,
		expireWake: make(chan struct{}, 1), refreshWake: make(chan struct{}, 1),
	}
	if r == nil {
		c.initErr = errors.New("deviceclient: 缓存缺少回源端")
		return c
	}
	if c.initErr = o.validate(); c.initErr != nil {
		return c
	}
	if c.metrics, c.initErr = newMetrics(o.Registerer); c.initErr != nil {
		return c
	}
	c.entries = lru.New[deviceKey, *authEntry](o.MaxEntries, 0, o.Clock)
	c.negatives = lru.New[deviceKey, negativeEntry](o.MaxNegativeEntries, o.NegativeTTL, o.Clock)
	c.observations = lru.New[deviceKey, observation](o.MaxObservedEntries, 0, o.Clock)
	c.rechecks = lru.New[deviceKey, struct{}](o.MaxEntries, o.RecheckInterval, o.Clock)
	return c
}

// Name 实现 app.Component。
func (*Cache) Name() string { return "device-auth-cache" }

// Cached 报告相同选项能否命中正缓存或负缓存，不改变访问顺序，不回源。
func (c *Cache) Cached(productKey, deviceName string, opts ...ReadOption) bool {
	if c.initErr != nil {
		return false
	}
	_, ok := c.lookup(deviceKey{productKey, deviceName}, readOpts(opts), false)
	return ok
}

// AuthContext 返回认证上下文。调用方须已核实产品存在并在未命中时取得连接准入名额。
func (c *Cache) AuthContext(ctx context.Context, productKey, deviceName string, opts ...ReadOption) (Entry, error) {
	return c.read(ctx, deviceKey{productKey, deviceName}, readOpts(opts), false)
}

// Recheck 在使用缓存的密钥验签失败后按设备限速回源。限速期间沿用有效条目及原 LoadTime。
func (c *Cache) Recheck(ctx context.Context, productKey, deviceName string, opts ...ReadOption) (Entry, error) {
	return c.read(ctx, deviceKey{productKey, deviceName}, readOpts(opts), true)
}

type result struct {
	entry Entry
	err   error
}

func (r result) meets(o readOptions) bool {
	return !r.entry.LoadTime.Before(o.after) &&
		(r.err != nil || o.withoutSecret || r.entry.Context.GetDeviceSecret() != "")
}

func (c *Cache) lookup(k deviceKey, o readOptions, touch bool) (result, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries.Peek(k); ok {
		if !c.opts.Clock.Now().Before(e.expiresAt) {
			if touch {
				c.removeLocked(e)
			}
			return result{}, false
		}
		r := result{entry: e.Entry}
		if !r.meets(o) {
			return result{}, false
		}
		if touch {
			c.entries.Get(k)
		}
		return r, true
	}
	n, ok := c.negatives.Peek(k)
	if !ok || n.loadTime.Before(o.after) {
		return result{}, false
	}
	if touch {
		c.negatives.Get(k)
	}
	return result{entry: Entry{LoadTime: n.loadTime}, err: n.err}, true
}

func (c *Cache) read(ctx context.Context, k deviceKey, o readOptions, force bool) (Entry, error) {
	if c.initErr != nil {
		return Entry{}, c.initErr
	}
	if k.productKey == "" || k.deviceName == "" || c.opts.Clock.Now().Before(o.after) {
		return Entry{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "设备认证键或回源时间不合法")
	}
	for {
		if !force {
			if r, ok := c.lookup(k, o, true); ok {
				return r.entry.copyFor(o), r.err
			}
		}
		r := c.load(ctx, k, o, force, false)
		if r.err != nil && !notFound(r.err) {
			return Entry{}, r.err
		}
		if r.meets(o) {
			return r.entry.copyFor(o), r.err
		}
		// 共享的在途读取可能早于本请求的代标记，或由无需密钥的证书连接发起。重新检查后按需补读。
		force = false
	}
}

// load 合并包括后台复核在内的同键回源。每个等待方只取消自己的等待，权威读取有独立的总时限。
func (c *Cache) load(ctx context.Context, k deviceKey, o readOptions, force, background bool) result {
	if err := ctx.Err(); err != nil {
		return result{err: err}
	}
	ch := c.flight.DoChan(k.flightKey(), func() (any, error) {
		if !background && (!force || !c.allowRecheck(k)) {
			if cached, ok := c.lookup(k, o, true); ok {
				return cached, nil
			}
		}
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.LoadTimeout)
		defer cancel()
		r := c.fetch(lctx, k, o)
		switch {
		case background:
			c.metrics.refreshes.WithLabelValues(outcome(r.err)).Inc()
		case force:
			c.metrics.rechecks.WithLabelValues(outcome(r.err)).Inc()
		}
		return r, nil
	})
	select {
	case <-ctx.Done():
		return result{err: ctx.Err()}
	case shared := <-ch:
		r, _ := shared.Val.(result)
		return r
	}
}

func (c *Cache) allowRecheck(k deviceKey) bool {
	admitted := false
	c.rechecks.GetOrAdd(k, func() struct{} { admitted = true; return struct{}{} })
	return admitted
}

func notFound(err error) bool {
	return errorx.IsReasonOf(err, devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_FOUND)
}
