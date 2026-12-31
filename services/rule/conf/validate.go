package conf

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Validate 禁止迁移账号复用业务角色。
func (m MigrateConfig) Validate() error {
	if m.AppRole == m.PlatformRole || m.SinkRole == m.PlatformRole || m.SinkRole == m.AppRole || m.AllowPlatform {
		return errors.New("rule: 部署角色冲突")
	}
	var sinkErr error
	if m.SinkRole != "" {
		sinkErr = db.ValidateIdentifier(m.SinkRole)
	}
	return errors.Join(
		m.Config.Validate(),
		db.ValidateIdentifier(m.AppRole),
		db.ValidateIdentifier(m.PlatformRole),
		sinkErr,
	)
}

// Validate 在打开连接前区分运行单元并阻止跨角色凭据混用。
func (c Config) Validate() error {
	if c.Units != "eval" && c.Units != "sink" {
		return errors.New("rule: units 只允许 eval 或 sink")
	}
	if c.DB.AllowPlatform || c.Migrate.Password != "" {
		return errors.New("rule: 运行时禁止使用平台主池或迁移口令")
	}
	if err := errors.Join(
		c.Rollout.Validate(c.App.Env),
		c.App.Validate(),
		c.DB.Validate(),
		c.NATS.Validate(),
		c.Sink.validate(c.Units),
		c.validateSigner(),
	); err != nil {
		return err
	}
	if c.Units == "sink" {
		return c.validateSink()
	}
	return c.validateEval()
}

func (c Config) hasEvalSecrets() bool {
	return c.KMS.Local.Keys != "" || c.KMS.Transit.Token != "" || c.KMS.Transit.TokenFile != "" ||
		c.Cache != nil && c.Cache.Password != "" || c.Pagination.Key != "" || c.Pagination.PreviousKey != "" ||
		c.DBPlatform.DSN != "" || c.DEKDB.DSN != "" || c.DBPlatform.Password != "" || c.DEKDB.Password != ""
}

func (c Config) validateSink() error {
	if c.hasEvalSecrets() || c.Purge.DB.Password != "" {
		return errors.New("rule: sink 不能加载 eval 的密钥或访问凭据")
	}
	if c.NATS.User != c.Identity() {
		return errors.New("rule: sink 需本组独立 NATS 用户")
	}
	if c.Rule.Target == "" || c.Rule.MaxAttempts != 1 || c.Rule.Timeout <= 0 || c.Rule.Timeout > time.Second {
		return errors.New("rule: sink 授权回调须指定目标、单次尝试和不超过 1s 的正超时")
	}
	return nil
}

func (c Config) validateIsolatedPools() error {
	if !c.DBPlatform.AllowPlatform || c.DEKDB.AllowPlatform || c.DB.DSN == c.DBPlatform.DSN ||
		c.DEKDB.DSN == c.DBPlatform.DSN {
		return errors.New("rule: 仅 db_platform 可持有平台权限")
	}
	return nil
}

func (c Config) validateEval() error {
	if c.Cache == nil || len(c.Pagination.Key) < 32 || c.GRPC.Addr == "" {
		return errors.New("rule: 缺少缓存、分页密钥或 gRPC 监听地址")
	}
	if c.App.StrictSecrets() && (c.Cache.Username != Name || c.NATS.User != "rule-eval") {
		return errors.New("rule: eval 缺少专用缓存和 NATS 用户")
	}
	if e, err := uuid.Parse(c.Latest.ProofEpoch); err != nil || e.Version() != 7 || e.String() != c.Latest.ProofEpoch {
		return errors.New("rule: latest.proof_epoch 必须为小写 UUIDv7")
	}
	if pool, ok := c.Script.Pools["r0"]; !ok || len(c.Script.Pools) != 1 || pool.Timeout <= 0 ||
		pool.Timeout > 2*time.Second {
		return errors.New("rule: script 仅允许 r0 独立池，正式脚本超时上限为 2s")
	}
	return errors.Join(
		c.validateIsolatedPools(),
		c.DBPlatform.Validate(),
		c.DEKDB.Validate(),
		c.Cache.Validate(),
		c.QuotaCache.validate(),
		c.KMS.Validate(c.IsProd()),
		c.Outbox.Validate(),
		c.ArchiveOutbox.Validate(),
		c.Leader.Validate(),
		c.Script.Validate(),
		c.validateAccess(),
		c.validateTokens(),
		c.RuleCommandTargets.Validate(),
		c.Subscription.validate(),
		c.Workflow.validate(),
		c.Telemetry.validate(cmp.Or(c.NATS.Partitions, mq.DefaultPartitions)),
	)
}

func (c QuotaCacheConfig) validate() error {
	if c.TTL < time.Minute || c.TTL > 10*time.Minute {
		return errors.New("rule: quota_cache.ttl 必须在 1 至 10 分钟之间")
	}
	if c.Capacity < 1000 || c.Capacity > 200_000 {
		return errors.New("rule: quota_cache.capacity 必须在 1000 至 200000 之间")
	}
	return nil
}

func (c Config) validateAccess() error {
	for name, client := range map[string]grpcx.ClientConfig{
		"device": c.Device, "iam": c.IAM, "product": c.Product, "scheduler": c.Scheduler,
		"data": c.Data, "command": c.Command, "alarm": c.Alarm, "notify": c.Notify,
	} {
		if client.Target == "" || client.Timeout <= 0 || client.MaxAttempts < 1 || client.MaxAttempts > 3 {
			return fmt.Errorf("rule: %s 须配置调用地址、超时及 1 到 3 次尝试", name)
		}
	}
	for service, perms := range c.Internal.Callers {
		for _, p := range perms {
			if !allowed(service, p) {
				return fmt.Errorf("rule: 内部权限 %s 禁止授予 %s", p, service)
			}
		}
	}
	return nil
}

func allowed(service, permission string) bool {
	switch service {
	case "alarm":
		return slices.Contains([]string{
			"rule:managedRule:upsert", "rule:managedRule:disable", "rule:managedRule:read",
			"rule:managedRule:preview", "rule:managedRule:checkObjects", "rule:alarmSignal:read",
		}, permission)
	case "notify":
		return permission == "rule:notification:check"
	case "script":
		return permission == "rule:ruleScript:resolve"
	case "command":
		return permission == "rule:commandDispatch:authorize"
	default:
		group, ok := strings.CutPrefix(service, "rule-sink-")
		return ok && mq.ValidSinkGroup(group) && permission == "rule:sink:authorizeAttempt"
	}
}

func (c Config) validateTokens() error {
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 ||
		pt.Audience != authn.DefaultPrincipalTokenConfig().Audience {
		return errors.New("rule: principal_token 签发方、受众或有效期非法")
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("rule: 入站公钥: %w", err)
	}
	for _, k := range pt.Keys {
		if k.Service == "apigw" {
			continue
		}
		if len(c.Internal.Callers[k.Service]) == 0 || !slices.Equal(k.PrincipalTypes, []string{"service"}) {
			return fmt.Errorf("rule: 未授权的服务公钥 %s", k.Service)
		}
	}
	for _, issuer := range pt.TrustedClientInfoIssuers {
		if issuer != "apigw" {
			return errors.New("rule: 客户端来源信息只能由 apigw 签发")
		}
	}
	return nil
}

var kidPattern = regexp.MustCompile(`^[a-z0-9]{1,32}$`)

func (c Config) validateSigner() error {
	if c.ServiceToken.Keys[c.ServiceToken.Active].PrivateKey == "" {
		return errors.New("rule: 缺少激活的出站签名密钥")
	}
	for kid, key := range c.ServiceToken.Keys {
		if !kidPattern.MatchString(kid) || key.PrivateKey == "" {
			return errors.New("rule: 签名密钥或 kid 非法")
		}
	}
	return nil
}
