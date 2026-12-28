package conf

import (
	"errors"
	"time"
)

// InternalConfig 限定内部方法调用者。只允许 rule 直接使用三个登记过的权限码。
type InternalConfig struct {
	Callers map[string][]string `koanf:"callers"`
}

// ExportConfig 限制任务数量、单元内同时执行的工作数和下载有效期。
type ExportConfig struct {
	MaxActiveTasks int           `koanf:"max_active_tasks"`
	MaxDailyTasks  int           `koanf:"max_daily_tasks"`
	Concurrency    int           `koanf:"concurrency"`
	DownloadTTL    time.Duration `koanf:"download_ttl"`
}

// RollupConfig 控制每租户的策略和序列配额、两个部署单元的轮询周期。
type RollupConfig struct {
	MaxPolicies      int           `koanf:"max_policies"`
	MaxSeries        int           `koanf:"max_series"`
	DispatchInterval time.Duration `koanf:"dispatch_interval"`
	WriteInterval    time.Duration `koanf:"write_interval"`
}

func (c *Config) validateAnalytics() error {
	if c.OSS.Endpoint != "" || c.App.StrictSecrets() {
		if err := c.OSS.Validate(); err != nil {
			return err
		}
		if c.OSS.RequestTimeout > 10*time.Second || c.OSS.MaxAttempts > 3 {
			return errors.New("oss.request_timeout 不得超过 10s，max_attempts 不得超过 3")
		}
	}
	if c.Rollup.MaxPolicies <= 0 || c.Rollup.MaxSeries <= 0 ||
		c.Rollup.DispatchInterval <= 0 || c.Rollup.WriteInterval <= 0 {
		return errors.New("rollup 的配额和轮询间隔必须为正数")
	}
	if !c.Has(UnitAPI) {
		return nil
	}
	return c.validateAnalyticsAPI()
}

func (c *Config) validateAnalyticsAPI() error {
	if c.Scheduler.Target == "" || c.Scheduler.Timeout <= 0 || c.Scheduler.Timeout > 2*time.Second {
		return errors.New("scheduler 端点必填，超时须在 (0,2s] 之间")
	}
	ex := c.Export
	if min(ex.MaxActiveTasks, ex.MaxDailyTasks, ex.Concurrency) < 1 || ex.Concurrency > 2 ||
		ex.DownloadTTL < time.Second || ex.DownloadTTL > 5*time.Minute {
		return errors.New("export 配额须为正，同时最多两步且下载有效期为 1s 到 5min")
	}
	return c.Internal.validate()
}

func (c InternalConfig) validate() error {
	for caller, perms := range c.Callers {
		if caller != "rule" {
			return errors.New("internal.callers 仅可配置 rule")
		}
		for _, p := range perms {
			switch p {
			case "data:property:aggregate", "data:ruleExecution:read", "data:ruleExecution:batchCheck":
			default:
				return errors.New("internal.callers.rule 包含未登记的内部权限码")
			}
		}
	}
	return nil
}
