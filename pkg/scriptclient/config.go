// Package scriptclient 供 processor、command、product 与 rule 调用 script-runner。
// 按租户路由，按产品脚本版本隔离在途中断，按池探测平台故障。重试由调用方的消息层处理。
package scriptclient

import (
	"cmp"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/grpcx"
)

// Config 是脚本客户端的配置。所有调用方使用相同的池名与专属表。
type Config struct {
	// DraftTimeout 为单次草稿调用设定截止时间。零值使用 5 秒，禁止延长。
	DraftTimeout time.Duration `koanf:"draft_timeout"`
	// Pools 由池名映射到 gRPC 地址。每个调用只尝试一次。
	Pools map[string]grpcx.ClientConfig `koanf:"pools"`
	// Dedicated 指定独占池的租户。这些池不参与共享池路由。
	Dedicated map[uuid.UUID]string `koanf:"dedicated"`
	// MaxInFlightPerTenant 是每进程每租户的批量调用在途上限，默认 2。
	MaxInFlightPerTenant int `koanf:"max_in_flight_per_tenant"`
	// MaxInFlightPerPool 是每进程每池的批量调用在途上限，0 表示不限。
	MaxInFlightPerPool int `koanf:"max_in_flight_per_pool"`
	// TenantWait 是依次等待租户、池名额的总时限，默认 200 ms。
	TenantWait time.Duration `koanf:"tenant_wait"`
	// PoolBreaker 控制池的故障检测与恢复。
	PoolBreaker PoolBreaker `koanf:"pool_breaker"`
}

// PoolBreaker 是按池熔断的参数，零值使用数据面契约第 16.8 节的默认值。
type PoolBreaker struct {
	// Failures 是连续平台故障次数阈值，默认 5。
	Failures int `koanf:"failures"`
	// ProbeInterval 是首次健康检查的间隔，默认 2 s。
	ProbeInterval time.Duration `koanf:"probe_interval"`
	// MaxProbeInterval 是探测失败后的退避上限，默认 30 s。
	MaxProbeInterval time.Duration `koanf:"max_probe_interval"`
	// CloseSuccesses 是恢复所需的连续探测成功次数，默认 3。
	CloseSuccesses int `koanf:"close_successes"`
	// WatchPeriod 是恢复后的观察期，期间再次失败立即打开，默认 60 s。
	WatchPeriod time.Duration `koanf:"watch_period"`
}

func (c Config) defaults() Config {
	c.DraftTimeout = cmp.Or(c.DraftTimeout, draftTimeout)
	c.MaxInFlightPerTenant = cmp.Or(c.MaxInFlightPerTenant, 2)
	c.TenantWait = cmp.Or(c.TenantWait, 200*time.Millisecond)
	b := &c.PoolBreaker
	b.Failures = cmp.Or(b.Failures, 5)
	b.ProbeInterval = cmp.Or(b.ProbeInterval, 2*time.Second)
	b.MaxProbeInterval = cmp.Or(b.MaxProbeInterval, 30*time.Second)
	b.CloseSuccesses = cmp.Or(b.CloseSuccesses, 3)
	b.WatchPeriod = cmp.Or(b.WatchPeriod, time.Minute)
	return c
}

// Validate 在创建连接前校验配置，不拨号。
func (c Config) Validate() error {
	_, err := c.defaults().routing()
	return err
}

func (c Config) routing() (router, error) {
	b := c.PoolBreaker
	switch {
	case c.DraftTimeout <= 0 || c.DraftTimeout > draftTimeout:
		return router{}, errors.New("scriptclient: draft_timeout 须为正且不超过 5 秒")
	case c.MaxInFlightPerTenant < 1 || c.MaxInFlightPerTenant > 16:
		return router{}, errors.New("scriptclient: max_in_flight_per_tenant 须为 1 至 16")
	case c.MaxInFlightPerPool < 0 || c.TenantWait <= 0:
		return router{}, errors.New("scriptclient: max_in_flight_per_pool 不能为负，tenant_wait 必须为正")
	case b.Failures < 1 || b.CloseSuccesses < 1 || b.WatchPeriod <= 0:
		return router{}, errors.New("scriptclient: 熔断阈值与观察期必须为正")
	case b.ProbeInterval <= 0 || b.MaxProbeInterval < b.ProbeInterval:
		return router{}, errors.New("scriptclient: 探测间隔必须为正且不超过退避上限")
	}
	return c.routes()
}

func (c Config) routes() (router, error) {
	for name, cfg := range c.Pools {
		if strings.TrimSpace(cfg.Target) == "" {
			return router{}, fmt.Errorf("scriptclient: 池 %q 的 target 为空", name)
		}
		if cfg.MaxAttempts < 0 || cfg.MaxAttempts > 1 {
			return router{}, fmt.Errorf("scriptclient: 池 %q 的 max_attempts 只能为 1", name)
		}
	}
	return newRouter(slices.Collect(maps.Keys(c.Pools)), c.Dedicated)
}

// RoutePool 计算租户的脚本池名，供模拟器和压测环境复用，无须连接 script-runner。
func RoutePool(names []string, dedicated map[uuid.UUID]string, tenantID uuid.UUID) (string, error) {
	r, err := newRouter(names, dedicated)
	if err != nil {
		return "", err
	}
	return r.pool(tenantID), nil
}

type router struct {
	shared    []string
	dedicated map[uuid.UUID]string
}

var validName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

var rulePoolName = regexp.MustCompile(`^r\d+(-[a-z0-9-]+)?$`)

// IsRulePool 区分 r0、r1 等规则专池与原产品脚本池，独占池可附加连字符和小写后缀。
func IsRulePool(name string) bool { return rulePoolName.MatchString(name) }

func newRouter(names []string, dedicated map[uuid.UUID]string) (router, error) {
	pools := make(map[string]bool, len(names))
	for _, name := range names {
		if IsRulePool(name) != IsRulePool(names[0]) {
			return router{}, errors.New("scriptclient: 规则和产品脚本禁止混用同一路由表")
		}
		if !validName.MatchString(name) || pools[name] {
			return router{}, fmt.Errorf("scriptclient: 脚本池名 %q 非法或重复", name)
		}
		pools[name] = true
	}
	for id, name := range dedicated {
		if _, found := pools[name]; !found || id == uuid.Nil {
			return router{}, fmt.Errorf("scriptclient: 专属池 %q 不存在或租户为空", name)
		}
		pools[name] = false
	}
	shared := make([]string, 0, len(names))
	for name, isShared := range pools {
		if isShared {
			shared = append(shared, name)
		}
	}
	if len(shared) == 0 {
		return router{}, errors.New("scriptclient: 至少需要一个共享脚本池")
	}
	slices.Sort(shared)
	return router{shared: shared, dedicated: maps.Clone(dedicated)}, nil
}

func (r router) pool(id uuid.UUID) string {
	if name, ok := r.dedicated[id]; ok {
		return name
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(id.String())) // hash.Hash.Write 保证不返回错误。
	return r.shared[uint(hash.Sum32())%uint(len(r.shared))]
}
