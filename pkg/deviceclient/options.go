package deviceclient

import (
	"errors"
	"math"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Options 限定每个 connector 副本的认证缓存。可从 DefaultOptions 开始按节点配置覆盖。
type Options struct {
	// MaxEntries 应不小于节点的 mqtt.max_connections。
	MaxEntries int
	// MaxNegativeEntries 与正缓存分开计数，以免随机设备名挤出有效凭据。
	MaxNegativeEntries int
	// MaxObservedEntries 是已观测版本的容量，下限为 MaxEntries。
	MaxObservedEntries int
	// TTL 和 TTLJitter 定义正缓存的存活时间与抖动比例。
	TTL       time.Duration
	TTLJitter float64
	// NegativeTTL 不超过 30 秒。
	NegativeTTL time.Duration
	// LoadTimeout 限制一次共享回源的总时长，包括因广播竞态引起的重新读取。
	LoadTimeout time.Duration
	// RefreshRate 是重连等情况下后台复核的每秒次数上限。
	RefreshRate int
	// RecheckInterval 是签名失败时同一设备两次主动回源的最短间隔。
	RecheckInterval time.Duration
	// Clock 为空时使用系统时钟。
	Clock clock.Clock
	// Registerer 为空时不导出缓存指标。
	Registerer prometheus.Registerer
	// OnChange 通知 connector 复核在线会话，执行时不持有缓存锁；回调不得阻塞。
	OnChange func(productKey, deviceName string)
}

// DefaultOptions 返回 connector 设计第 11 节的单节点默认值。
func DefaultOptions() Options {
	return Options{
		MaxEntries: 50000, MaxNegativeEntries: 10000, MaxObservedEntries: 50000,
		TTL: 5 * time.Minute, TTLJitter: 0.1, NegativeTTL: 30 * time.Second,
		LoadTimeout: 3 * time.Second, RefreshRate: 500, RecheckInterval: 10 * time.Second,
	}
}

func (o *Options) defaults() {
	d := DefaultOptions()
	if o.MaxEntries == 0 {
		o.MaxEntries = d.MaxEntries
	}
	if o.MaxNegativeEntries == 0 {
		o.MaxNegativeEntries = d.MaxNegativeEntries
	}
	o.MaxObservedEntries = max(o.MaxObservedEntries, o.MaxEntries)
	if o.TTL == 0 {
		o.TTL = d.TTL
		if o.TTLJitter == 0 {
			o.TTLJitter = d.TTLJitter
		}
	}
	if o.NegativeTTL == 0 {
		o.NegativeTTL = min(d.NegativeTTL, o.TTL)
	}
	if o.LoadTimeout == 0 {
		o.LoadTimeout = d.LoadTimeout
	}
	if o.RefreshRate == 0 {
		o.RefreshRate = d.RefreshRate
	}
	if o.RecheckInterval == 0 {
		o.RecheckInterval = d.RecheckInterval
	}
	if o.Clock == nil {
		o.Clock = clock.Real()
	}
}

func (o Options) validate() error {
	switch {
	case o.MaxEntries <= 0 || o.MaxNegativeEntries <= 0:
		return errors.New("deviceclient: 正负缓存容量必须大于 0")
	case o.TTL <= 0 || o.TTLJitter < 0 || o.TTLJitter > 0.5 || math.IsNaN(o.TTLJitter):
		return errors.New("deviceclient: 正缓存 TTL 必须大于 0，抖动比例取值 0～0.5")
	case o.NegativeTTL <= 0 || o.NegativeTTL > 30*time.Second || o.NegativeTTL > o.TTL:
		return errors.New("deviceclient: 负缓存 TTL 必须为正且不超过 30 秒和正缓存 TTL")
	case o.LoadTimeout <= 0 || o.RecheckInterval <= 0 || o.RefreshRate <= 0 || o.RefreshRate > int(time.Second):
		return errors.New("deviceclient: 回源时限、复核间隔及刷新速率不合法")
	}
	return nil
}

type readOptions struct {
	after         time.Time
	withoutSecret bool
}

// ReadOption 限制一次读取所接受的认证上下文。
type ReadOption func(*readOptions)

// LoadedAfter 要求读取开始时间不早于 t；多次指定时以最晚的时间为准。
func LoadedAfter(t time.Time) ReadOption {
	return func(o *readOptions) {
		if t.After(o.after) {
			o.after = t
		}
	}
}

// WithoutSecret 用于证书认证。返回值不含密钥，本次回源也不会将密钥放入缓存。
func WithoutSecret() ReadOption {
	return func(o *readOptions) { o.withoutSecret = true }
}

func readOpts(opts []ReadOption) readOptions {
	var o readOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}
