package tdx

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
)

// GuardConfig 是查询保护参数（TD-47，默认值以 data 服务配置为准）。
type GuardConfig struct {
	// MaxConcurrentPerTenant 是单租户并发查询上限。
	MaxConcurrentPerTenant int `koanf:"max_concurrent_per_tenant"`
	// MaxPoints 是单序列最大点数（即 LIMIT 上限）。
	MaxPoints int `koanf:"max_points"`
	// MaxDevices 是单次请求最多设备数（设备过滤个数与 SLIMIT 的上限）。
	MaxDevices int `koanf:"max_devices"`
}

// DefaultGuardConfig 返回 TD-47 的默认值。
func DefaultGuardConfig() GuardConfig {
	return GuardConfig{MaxConcurrentPerTenant: 8, MaxPoints: 10_000, MaxDevices: 100}
}

// Validate 校验配置。
func (c GuardConfig) Validate() error {
	if c.MaxConcurrentPerTenant <= 0 || c.MaxPoints <= 0 || c.MaxDevices <= 0 {
		return errors.New("tdx: 查询保护参数必须大于 0")
	}
	return nil
}

// Guard 是查询保护：租户并发上限、点数与设备数上限、时间范围不超过保留期。
// 被拒绝的查询计入 iot_tdx_query_rejected_total{reason}。并发安全。
type Guard struct {
	cfg      GuardConfig
	clock    clock.Clock
	rejected *prometheus.CounterVec

	mu       sync.Mutex
	inflight map[string]int
}

// NewGuard 创建查询保护；reg 为 nil 时不注册指标，clk 为 nil 时使用系统时钟。
func NewGuard(cfg GuardConfig, clk clock.Clock, reg prometheus.Registerer) (*Guard, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if clk == nil {
		clk = clock.Real()
	}
	rejected := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "query_rejected_total",
		Help: "被查询保护拒绝的查询数，reason 取 concurrency、points、range。",
	}, []string{"reason"})
	if reg != nil {
		if err := register(reg, rejected); err != nil {
			return nil, err
		}
	}
	return &Guard{cfg: cfg, clock: clk, rejected: rejected, inflight: make(map[string]int)}, nil
}

// Check 校验查询的点数、设备数与时间范围；keep 为租户档位库的保留期（0 表示不校验时间范围）。
func (g *Guard) Check(q *Query, keep time.Duration) error {
	if q.limit > g.cfg.MaxPoints {
		g.rejected.WithLabelValues("points").Inc()
		return ErrQueryPoints.WithMetadata("limit", strconv.Itoa(q.limit), "max", strconv.Itoa(g.cfg.MaxPoints))
	}
	if len(q.devices) > g.cfg.MaxDevices || q.slimit > g.cfg.MaxDevices {
		g.rejected.WithLabelValues("points").Inc()
		return ErrQueryPoints.WithMessage("单次查询的设备数超过上限").WithMetadata("max", strconv.Itoa(g.cfg.MaxDevices))
	}
	if keep > 0 && q.from.Before(g.clock.Now().Add(-keep)) {
		g.rejected.WithLabelValues("range").Inc()
		return ErrQueryRange.WithMetadata("keep", keep.String())
	}
	return nil
}

// Acquire 占用租户的一个并发查询名额，超出上限返回 ErrQueryConcurrency；成功时调用方必须调用 release。
func (g *Guard) Acquire(tenantID string) (release func(), err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.inflight[tenantID] >= g.cfg.MaxConcurrentPerTenant {
		g.rejected.WithLabelValues("concurrency").Inc()
		return nil, ErrQueryConcurrency.WithMetadata("max", strconv.Itoa(g.cfg.MaxConcurrentPerTenant))
	}
	g.inflight[tenantID]++
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.inflight[tenantID]--
			if g.inflight[tenantID] <= 0 {
				delete(g.inflight, tenantID)
			}
		})
	}, nil
}
