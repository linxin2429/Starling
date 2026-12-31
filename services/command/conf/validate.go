package conf

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/productclient"
)

// Validate 校验迁移账号、平台账号与租户账号分离。
func (m MigrateConfig) Validate() error {
	var roleErr error
	if m.AppRole == m.PlatformRole || m.AllowPlatform {
		roleErr = errors.New("migrate 的角色配置无效")
	}
	return errors.Join(m.Config.Validate(), db.ValidateIdentifier(m.AppRole),
		db.ValidateIdentifier(m.PlatformRole), roleErr)
}

// Validate 在创建任何客户端之前检查配置与跨字段约束。
func (c Config) Validate() error {
	return errors.Join(
		c.Migration().Validate(), c.DB.Validate(), c.DBPlatform.Validate(), c.QueryPoolConfig().Validate(),
		c.NATS.Validate(), c.Outbox.Validate(), c.Leader.Validate(), c.Cache.Validate(), c.Script.Validate(),
		c.Rollout.Validate(c.App.Env),
		c.validateRule(), c.validateAccess(), c.validateTokens(), c.validateLimits(), c.validateWorkers(),
	)
}

func (c Config) validateAccess() error {
	var errs []error
	if c.DB.AllowPlatform || !c.DBPlatform.AllowPlatform || c.DB.DSN == c.DBPlatform.DSN {
		errs = append(errs, errors.New("只有 db_platform 可使用独立的平台角色"))
	}
	if c.GRPC.Addr == "" || c.GRPC.MaxConnectionAgeGrace <= 33*time.Second ||
		c.GRPC.GracefulTimeout <= 33*time.Second || c.App.Shutdown.Timeout <= 33*time.Second {
		errs = append(errs, errors.New("grpc.addr 不能为空，连接宽限、优雅停止和进程退出超时均须超过 33 秒"))
	}
	for name, client := range map[string]grpcx.ClientConfig{
		"device": c.Device, "product": c.Product, "scheduler": c.Scheduler.ClientConfig, "iam": c.IAM,
	} {
		if client.Target == "" || client.Timeout <= 0 || client.MaxAttempts < 1 || client.MaxAttempts > 3 {
			errs = append(errs, fmt.Errorf("%s 须配置目标、正超时及 1 到 3 次尝试", name))
		}
	}
	if len(c.Pagination.Key) < 32 {
		errs = append(errs, errors.New("pagination.key 至少 32 字节"))
	}
	return errors.Join(errs...)
}

var kidPattern = regexp.MustCompile(`^[a-z0-9]{1,32}$`)

func (c Config) validateTokens() error {
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 ||
		pt.Audience != authn.DefaultPrincipalTokenConfig().Audience {
		return errors.New("principal_token 的签发方、有效期或受众无效")
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("principal_token.keys: %w", err)
	}
	return errors.Join(validateVerifiers(pt.Keys), c.validateSigner())
}

func validateVerifiers(keys map[string]authn.VerifierKeyConfig) error {
	for _, key := range keys {
		if key.Service == "rule" && len(key.PrincipalTypes) == 1 && key.PrincipalTypes[0] == "service" {
			continue
		}
		if key.Service != "apigw" {
			return errors.New("principal_token.keys 只允许 apigw 和签发服务主体的 rule")
		}
		for _, typ := range key.PrincipalTypes {
			if typ != "user" && typ != "app" && typ != "service" {
				return errors.New("principal_types 只能包含 user、app、service")
			}
		}
	}
	return nil
}

func (c Config) validateSigner() error {
	if c.ServiceToken.Keys[c.ServiceToken.Active].PrivateKey == "" {
		return errors.New("service_token.active 须指向可用的私钥")
	}
	for kid, key := range c.ServiceToken.Keys {
		if !kidPattern.MatchString(kid) || key.PrivateKey == "" {
			return errors.New("service_token.keys 的 kid 或密钥无效")
		}
	}
	return nil
}

func (c Config) validateLimits() error {
	q, s, a := c.Query, c.Sync, c.Async
	switch {
	case c.Jobs.Retention < 30*24*time.Hour:
		return errors.New("jobs.retention 须至少为 30 天")
	case q.StatementTimeout <= 0 || q.StatementTimeout >= 5*time.Second:
		return errors.New("query.statement_timeout 须大于零且小于 5 秒")
	case q.ConcurrencyPerTenant < 1 || q.ConcurrencyPerTenant > int(c.QueryDB.MaxConns):
		return errors.New("query.concurrency_per_tenant 超出查询池容量")
	case s.DefaultTimeout < time.Second || s.DefaultTimeout > 30*time.Second:
		return errors.New("sync.default_timeout 须在 1 至 30 秒")
	case s.MaxInflightPerTenant < 1 || s.MaxInflight < s.MaxInflightPerTenant:
		return errors.New("sync 的每租户并发上限须为正且不超过总并发上限")
	case a.DefaultTTL < 10*time.Second || a.DefaultTTL > 7*24*time.Hour:
		return errors.New("async.default_ttl 须在 10 秒至 7 天")
	case c.Queue.MaxLength < 1 || c.Queue.MaxLength > 128:
		return errors.New("queue.max_length 须在 1 至 128")
	default:
		return c.validateClients()
	}
}

func (c Config) validateClients() error {
	p, s, b := c.ProductCache, c.Script, c.Scheduler.Breaker
	switch {
	case s.MaxInFlightPerTenant < 1 || s.MaxInFlightPerTenant > 16 || s.TenantWait < 0 ||
		s.TenantWait > 1500*time.Millisecond:
		return errors.New("script 每租户在途数须在 1 至 16，等待时长须在 0 至 1.5 秒")
	case b.Failures < 1 || b.Timeout <= 0:
		return errors.New("scheduler.breaker 参数必须为正")
	case p.CompiledMaxEntries < 1 || p.CompiledMaxBytes < 1 || p.RefreshRate < 1:
		return errors.New("product_cache 缓存容量和刷新速率须为正")
	case p.NegativeTTL <= 0 || p.NegativeTTL > productclient.MaxNegativeTTL || p.TTL < p.NegativeTTL:
		return errors.New("product_cache 负缓存有效期应在 0 到 30 秒之间且不超过正缓存")
	default:
		return nil
	}
}

func (c Config) validateWorkers() error {
	r, t, f := c.Resend, c.TimerRegister, c.Finalize
	switch {
	case r.Delay < 0 || r.Batch < 1 || r.Batch > 128 || r.Interval <= 0:
		return errors.New("resend 批次或间隔无效")
	case f.Interval <= 0 || f.Grace < 0 || f.MaxAttempts < 1 || f.RedispatchRate < 1:
		return errors.New("finalize 扫描周期、宽限、尝试次数或速率无效")
	case t.Batch < 1 || t.Batch > 500 || t.RetryRatePerTenant < 10 || t.RetryRatePerTenant > 1000:
		return errors.New("timer_register 每批应为 1 至 500，每租户每秒登记速率应为 10 至 1000")
	default:
		return c.validateRebuild()
	}
}

func (c Config) validateRebuild() error {
	b := c.QueueRebuild
	switch {
	case b.CheckInterval <= 0 || b.ReconcileInterval <= 0 || b.DevicesPerSecond < 1:
		return errors.New("queue_rebuild 的间隔和设备速率必须为正")
	case c.Stats.Interval <= 0 || c.Broadcast.Rate <= 0:
		return errors.New("stats.interval 和 broadcast.rate 须为正")
	default:
		return nil
	}
}

func (c Config) validateRule() error {
	if err := c.Grant.validate(); err != nil {
		return err
	}
	if c.Rule.Target == "" || c.Rule.Timeout <= 0 || c.Rule.Timeout > time.Second || c.Rule.MaxAttempts != 1 {
		return errors.New("rule 须配置目标、至多一秒的正超时及单次尝试")
	}
	if c.RuleAction.Retention < 30*24*time.Hour || c.RuleAction.Retention > c.Retention {
		return errors.New("rule_action.retention 不得短于 30 天或长于指令保留期")
	}
	for caller, perms := range c.Internal.Callers {
		if caller != "rule" {
			return errors.New("internal.callers 只允许 rule")
		}
		for _, perm := range perms {
			if perm != "command:ruleCommand:issue" && perm != "command:ruleCommand:read" {
				return errors.New("internal.callers 只能授予规则指令下发和核实权限")
			}
		}
	}
	return c.RuleCommandTargets.Validate()
}

func (g GrantConfig) validate() error {
	if g.RenewInterval <= 0 || g.RenewInterval >= g.MaxAge || g.MaxAge > 5*time.Second ||
		g.DispatchTTL <= 0 || g.DispatchTTL > time.Second || g.DispatchTTL > g.MaxAge {
		return errors.New("grant 须按最长期限复核，派发许可最长一秒")
	}
	return nil
}
