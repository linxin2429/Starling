package conf

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// Validate 禁止将运行账号用作迁移身份。
func (m MigrateConfig) Validate() error {
	if m.AppRole == m.PlatformRole || m.AllowPlatform {
		return errors.New("notify: 迁移角色冲突")
	}
	if err := errors.Join(m.Config.Validate(), db.ValidateIdentifier(m.AppRole), db.
		ValidateIdentifier(m.PlatformRole)); err != nil {
		return err
	}
	c, err := pgx.ParseConfig(m.DSN)
	if err != nil || c.User == m.AppRole || c.User == m.PlatformRole {
		return errors.New("notify: 迁移需要独立迁移账号")
	}
	return nil
}

// Validate 在打开网络或数据库前检查运行单元、凭据隔离及内部调用者范围。
func (c Config) Validate() error {
	if c.Units != "api" && c.Units != "egress" {
		return errors.New("notify: units 只能为 api 或 egress")
	}
	if c.Migrate.Password != "" || c.Migrate.AllowPlatform {
		return errors.New("notify: 运行单元禁止持有迁移凭据")
	}
	if c.Migrate.DSN != "" {
		cfg, err := pgx.ParseConfig(c.Migrate.DSN)
		if err != nil || cfg.Password != "" {
			return errors.New("notify: 迁移连接不可包含内嵌口令")
		}
	}
	if err := errors.Join(c.App.Validate(), c.validateSigner(), c.Egress.Validate(),
		c.Rollout.Validate(c.App.Env)); err != nil {
		return err
	}
	if c.Units == "egress" {
		return c.validateEgress()
	}
	return c.validateAPI()
}

func (c Config) validateSigner() error {
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.Audience != authn.DefaultPrincipalTokenConfig().Audience || pt.TTL <= 0 ||
		pt.TTL > time.Minute || pt.Leeway < 0 {
		return errors.New("notify: 服务令牌签发参数无效")
	}
	pattern := regexp.MustCompile("^[a-z0-9]{1,32}$")
	for id, k := range c.ServiceToken.Keys {
		if !pattern.MatchString(id) || k.PrivateKey == "" {
			return errors.New("notify: 无效的签发密钥或标识")
		}
	}
	if c.ServiceToken.Keys[c.ServiceToken.Active].PrivateKey == "" {
		return errors.New("notify: 缺少当前角色服务签发密钥")
	}
	if _, err := c.ServiceToken.SigningKeys(); err != nil {
		return fmt.Errorf("notify: 服务签名器: %w", err)
	}
	return nil
}

func (c Config) validateEgress() error {
	if c.Purge.DB.Password != "" {
		return errors.New("notify: 出站单元不能访问数据库")
	}
	for _, pool := range []*db.Config{&c.DB, &c.DEKDB, &c.DBPlatform, &c.Migrate.Config} {
		if pool.DSN != "" || pool.Password != "" {
			return errors.New("notify: 出站单元不能访问数据库")
		}
	}
	if c.hasBus() {
		return errors.New("notify: 出站单元不能访问消息总线")
	}
	if c.KMS.Local.Keys != "" || c.KMS.Transit.Token != "" || c.KMS.Transit.TokenFile != "" ||
		c.Pagination.Key != "" || c.Pagination.PreviousKey != "" || c.PIIHMACKey != "" ||
		c.PIIHMACPreviousKey != "" ||
		len(c.PrincipalToken.Keys) > 0 {
		return errors.New("notify: 出站单元不得持有控制面密钥")
	}
	return validateClient(c.Notify)
}

func (c Config) hasBus() bool {
	n := c.NATS
	return len(n.Servers) > 0 || n.User != "" || n.Password != "" || n.CredsPath != "" ||
		n.NKeySeed != "" || n.Token != ""
}

func validateClient(c grpcx.ClientConfig) error {
	if c.Target == "" || c.Timeout <= 0 || c.Timeout > 2*time.Second || c.MaxAttempts != 1 {
		return errors.New("notify: 固定服务目标、最多两秒的正超时和单次尝试必填")
	}
	return nil
}

func (c Config) validateAPI() error {
	if c.GRPC.Addr == "" || c.GRPC.Addr == c.App.Admin.Addr {
		return errors.New("notify: gRPC 监听地址缺失或冲突")
	}
	if err := c.validatePrivacy(); err != nil {
		return err
	}
	if c.NATS.User != "notify-api" {
		return errors.New("notify: 控制面必须使用 notify-api 独立消息账号")
	}
	if len(c.Egress.Targets) > 0 || len(c.Egress.EnabledChannels) > 0 {
		return errors.New("notify: 控制面不得加载外发目的或启用外部通道")
	}
	if c.Outbox.InboxRetention > 0 && c.Outbox.InboxRetention < outbox.DefaultInboxRetention ||
		c.Outbox.Retention != 0 && c.Outbox.Retention < outbox.DefaultRetention {
		return errors.New("notify: 消息去重至少保留30天，已发布记录至少保留7天")
	}
	return errors.Join(
		c.validatePools(), c.NATS.Validate(), c.KMS.Validate(c.IsProd()), c.Leader.
			Validate(), c.Outbox.Validate(),
		validateClient(c.IAM), validateClient(c.Rule), validateClient(c.Alarm),
		c.validateAccess(), c.Worker.validate(), c.Delivery.Validate(),
	)
}

func (c Config) validatePools() error {
	if c.DB.AllowPlatform || c.DEKDB.AllowPlatform || !c.DBPlatform.AllowPlatform ||
		c.Migrate.AppRole == c.Migrate.PlatformRole {
		return errors.New("notify: 平台角色须与业务角色隔离")
	}
	for _, pool := range []*db.Config{&c.DB, &c.DEKDB, &c.DBPlatform} {
		if err := pool.Validate(); err != nil {
			return err
		}
		role := c.Migrate.AppRole
		if pool.AllowPlatform {
			role = c.Migrate.PlatformRole
		}
		cfg, err := pgx.ParseConfig(pool.DSN)
		if err != nil || cfg.User != role {
			return errors.New("notify: 数据库账号与登记的部署角色不一致")
		}
	}
	return nil
}

func (c Config) validateAccess() error {
	allowed := callers()
	for svc, perms := range c.Internal.Callers {
		if allowed[svc] == nil {
			return fmt.Errorf("notify: 未授权的内部调用者 %q", svc)
		}
		for _, p := range perms {
			if !slices.Contains(allowed[svc], p) {
				return fmt.Errorf("notify: %s 不能授予 %s", svc, p)
			}
		}
	}
	pt := c.PrincipalToken
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("notify: 验签密钥: %w", err)
	}
	if !slices.Equal(pt.TrustedClientInfoIssuers, []string{"apigw"}) {
		return errors.New("notify: 仅信任网关传入客户端信息")
	}
	for _, k := range pt.Keys {
		if k.Service == "apigw" {
			continue
		}
		if len(c.Internal.Callers[k.Service]) == 0 || !slices.Equal(k.PrincipalTypes, []string{"service"}) {
			return errors.New("notify: 非网关只能签发已授权服务主体")
		}
	}
	return nil
}

func (w WorkerConfig) validate() error {
	if w.Parallel < 1 || w.Parallel > 32 || w.Batch < 1 || w.Batch > 64 || w.Poll <= 0 || w.Poll > time.Second {
		return errors.New("notify: 本地并发、领取批量或扫描间隔越界")
	}
	return nil
}

func (c Config) validatePrivacy() error {
	if len(c.PIIHMACKey) < 32 || len(c.Pagination.Key) < 32 || c.PIIHMACKey == c.Pagination.Key ||
		c.PIIHMACKey == c.Pagination.PreviousKey {
		return errors.New("notify: 目的指纹密钥与分页密钥必须独立且至少32字节")
	}
	if previous := c.PIIHMACPreviousKey; previous != "" && (len(previous) < 32 || previous == c.PIIHMACKey ||
		previous == c.Pagination.Key || previous == c.Pagination.PreviousKey) {
		return errors.New("notify: 旧目的指纹密钥须与当前及分页密钥独立")
	}
	return nil
}
