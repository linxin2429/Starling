package conf

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Policy 是单项依赖的熔断阈值与恢复参数。
type Policy struct {
	Failures         int           `koanf:"failures"`
	CloseSuccesses   int           `koanf:"close_successes"`
	ProbeInterval    time.Duration `koanf:"probe_interval"`
	MaxProbeInterval time.Duration `koanf:"max_probe_interval"`
	WatchPeriod      time.Duration `koanf:"watch_period"`
}

// StreamPolicy 为两类流增加停顿与剩余容量阈值。
type StreamPolicy struct {
	Policy       `koanf:",squash"`
	StallTimeout time.Duration `koanf:"stall_timeout"`
	MinFreeRatio float64       `koanf:"min_free_ratio"`
}

// Breakers 分别配置 EVENTS 与 SCRIPT_RETRY、产品回源、脚本池及两项降级依赖。
type Breakers struct {
	Stream    StreamPolicy `koanf:"stream"`
	Product   Policy       `koanf:"product"`
	Pool      Policy       `koanf:"pool"`
	Scheduler Policy       `koanf:"scheduler"`
	Valkey    Policy       `koanf:"valkey"`
}

func defaultBreakers() Breakers {
	passive := Policy{Failures: 5, CloseSuccesses: 3, ProbeInterval: 5 * time.Second}
	active := passive
	active.MaxProbeInterval, active.WatchPeriod = 30*time.Second, time.Minute
	b := Breakers{
		Product: active, Pool: active, Scheduler: passive, Valkey: passive,
		Stream: StreamPolicy{Policy: active, StallTimeout: 10 * time.Second, MinFreeRatio: .05},
	}
	b.Scheduler.Failures = 3
	b.Pool.ProbeInterval = 2 * time.Second
	b.Stream.Failures = 1
	return b
}

func (b Breakers) validate() error {
	s := b.Stream
	if s.StallTimeout < 8*time.Second || s.StallTimeout > 30*time.Second ||
		s.MinFreeRatio < .01 || s.MinFreeRatio > .5 || s.Failures != 1 {
		return errors.New("breaker.stream 停顿时限为 8～30s，剩余比例为 0.01～0.5，流满一次即熔断")
	}
	for name, p := range map[string]Policy{
		"stream": s.Policy, "product": b.Product, "pool": b.Pool, "scheduler": b.Scheduler, "valkey": b.Valkey,
	} {
		if err := p.validate(name); err != nil {
			return err
		}
	}
	return nil
}

func (p Policy) validate(name string) error {
	if p.Failures < 1 || p.Failures > 100 || p.CloseSuccesses < 1 || p.CloseSuccesses > 10 ||
		p.ProbeInterval < time.Second || p.ProbeInterval > time.Minute {
		return fmt.Errorf("breaker.%s 失败阈值为 1～100，恢复成功次数为 1～10，探测间隔为 1s～1min", name)
	}
	if name == "scheduler" || name == "valkey" {
		if p.MaxProbeInterval != 0 || p.WatchPeriod != 0 {
			return fmt.Errorf("breaker.%s 不启用后台探测", name)
		}
		return nil
	}
	if p.MaxProbeInterval < p.ProbeInterval || p.WatchPeriod < 10*time.Second || p.WatchPeriod > 10*time.Minute {
		return fmt.Errorf("breaker.%s 退避上限不能小于探测间隔，观察期为 10s～10min", name)
	}
	return nil
}

func (c Config) validateLimits() error {
	v, p := c.ValidatorCache, c.ProductCache
	switch {
	case v.MaxEntries < 1 || v.MaxEntries > 200000 || v.MaxBytes < 16<<20:
		return errors.New("validator_cache 容量应为 1～200000 条且不小于 16 MiB")
	case p.MaxEntries <= 0 || p.TTL <= 0 || p.TTLJitter < 0 || p.TTLJitter > .5 ||
		p.NegativeTTL <= 0 || p.NegativeTTL > min(30*time.Second, p.TTL) || p.RefreshRate <= 0:
		return errors.New("product_cache 容量、刷新率、TTL 与负缓存时限不合法")
	case c.ScriptOverride.PollInterval < time.Second || c.ScriptOverride.PollInterval > 10*time.Second:
		return errors.New("script_override.poll_interval 应为 1～10s")
	case c.Scheduler.MaxAttempts < 1 || c.Scheduler.MaxAttempts > 3:
		return errors.New("scheduler.max_attempts 应为 1～3")
	}
	return nil
}

func (c Config) validateScripts() error {
	s := c.ScriptClient()
	if err := s.Validate(); err != nil {
		return fmt.Errorf("script: %w", err)
	}
	if s.MaxInFlightPerTenant < 1 || s.MaxInFlightPerTenant > 8 ||
		s.MaxInFlightPerPool < s.MaxInFlightPerTenant || s.MaxInFlightPerPool > 64 {
		return errors.New("script 并发限制每租户为 1～8，每池为 1～64 且不小于租户上限")
	}
	if s.TenantWait != 200*time.Millisecond {
		return errors.New("script.tenant_wait 固定为 200ms")
	}
	for name, cfg := range s.Pools {
		if cfg.MaxAttempts != 1 {
			return fmt.Errorf("script.pools.%s.max_attempts 须为 1", name)
		}
	}
	seen := make(map[string]bool)
	pattern := regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,31}$")
	for _, name := range c.Script.DrainingPools {
		if _, active := s.Pools[name]; active || seen[name] || !pattern.MatchString(name) {
			return fmt.Errorf("script.draining_pools 池名 %q 非法、重复或仍在路由中", name)
		}
		seen[name] = true
	}
	return nil
}
