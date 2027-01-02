package conf

import (
	"errors"
	"fmt"
	"slices"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
)

// SecretPolicy 拒绝共享开发数据库和 Valkey 口令。按环境生成的开发凭据由 app.dev_secret_sha256 追加。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: []string{
		"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD
		"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD
		"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD
		"96c4f6c01110a0e2d55c4b2237c050ae0c30b6dd695b7c3f9e43e0a4edb4e88b", // IOT_VALKEY_RULE_PASSWORD
	}}
}

// LoadConfig 依次应用默认值、配置文件、环境变量及密钥文件。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	c := DefaultConfig()
	var mode struct {
		Units string `koanf:"units"`
	}
	if err := load(&mode, path, append(slices.Clip(opts), conf.WithEnvSections("units"))...); err != nil {
		return Config{}, err
	}
	if mode.Units == "sink" {
		c.Cache = nil
	}
	if err := load(&c, path, opts...); err != nil {
		return Config{}, err
	}
	return c, nil
}

// Migration 包含迁移与首次预建分区所需配置。
type Migration struct {
	App     app.Config    `koanf:"app"`
	Migrate MigrateConfig `koanf:"migrate"`
}

// Migration 去掉与独立迁移任务无关的运行时凭据。
func (c Config) Migration() Migration {
	return Migration{App: c.App, Migrate: c.Migrate}
}

// IsProd 标记只能前滚的环境。
func (c Migration) IsProd() bool { return c.App.IsProd() }

// Validate 验证连接和部署角色。
func (c Migration) Validate() error {
	return errors.Join(c.App.Validate(), c.Migrate.Validate())
}

// LoadMigration 独立迁移作业无需挂载其余运行时凭据。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	m := DefaultConfig().Migration()
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate"))
	if err := load(&m, path, opts...); err != nil {
		return Migration{}, err
	}
	return m, nil
}

// Recovery 是来源恢复命令的配置，沿用执行单元的业务账号与 NATS 账号，不读取其余凭据。
type Recovery struct {
	App  app.Config `koanf:"app"`
	DB   db.Config  `koanf:"db"`
	NATS mq.Config  `koanf:"nats"`
}

// IsProd 决定是否检查生产密钥。
func (c Recovery) IsProd() bool { return c.App.IsProd() }

// Validate 校验两处连接，不接受绕过租户隔离的账号。
func (c Recovery) Validate() error {
	if c.DB.AllowPlatform {
		return errors.New("rule: 恢复命令不使用平台账号")
	}
	return errors.Join(c.App.Validate(), c.DB.Validate(), c.NATS.Validate())
}

// LoadRecovery 读取执行单元的配置文件与环境变量中恢复命令需要的部分。
func LoadRecovery(path string, opts ...conf.Option) (Recovery, error) {
	d := DefaultConfig()
	c := Recovery{App: d.App, DB: d.DB, NATS: d.NATS}
	if err := load(&c, path, append(slices.Clip(opts), conf.WithEnvSections("app", "db", "nats"))...); err != nil {
		return Recovery{}, err
	}
	return c, c.Validate()
}

func load(target any, path string, opts ...conf.Option) error {
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix), conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(target, all...); err != nil {
		return fmt.Errorf("rule: 加载配置: %w", err)
	}
	return nil
}
