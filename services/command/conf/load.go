package conf

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
)

// SecretPolicy 拒绝共享开发数据库和 Valkey 口令。按环境生成的开发凭据由 app.dev_secret_sha256 追加。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: []string{
		"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD
		"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD
		"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD
		"3d3af7d609839200b8941b3d4d4db1dde281c619d9c6317b65f4a7331ba1e05c", // IOT_VALKEY_COMMAND_PASSWORD
	}}
}

// LoadConfig 依次应用默认值、配置文件、环境变量及密钥文件。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	c := DefaultConfig()
	if err := load(&c, path, opts...); err != nil {
		return Config{}, err
	}
	return c, nil
}

// Migration 包含迁移与首次预建分区所需配置。
type Migration struct {
	App       app.Config    `koanf:"app"`
	Migrate   MigrateConfig `koanf:"migrate"`
	Retention time.Duration `koanf:"retention"`
}

// Migration 去掉与独立迁移任务无关的运行时凭据。
func (c Config) Migration() Migration {
	return Migration{App: c.App, Migrate: c.Migrate, Retention: c.Retention}
}

// IsProd 标记只能前滚的环境。
func (c Migration) IsProd() bool { return c.App.IsProd() }

// Validate 验证连接、角色和分区保留时长。
func (c Migration) Validate() error {
	var err error
	if c.Retention < 8*24*time.Hour || c.Retention > 365*24*time.Hour {
		err = errors.New("retention 须在 8 至 365 天")
	}
	return errors.Join(c.App.Validate(), c.Migrate.Validate(), err)
}

// LoadMigration 独立迁移作业无需挂载其余运行时凭据。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	m := DefaultConfig().Migration()
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate", "retention"))
	if err := load(&m, path, opts...); err != nil {
		return Migration{}, err
	}
	return m, nil
}

func load(target any, path string, opts ...conf.Option) error {
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix), conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(target, all...); err != nil {
		return fmt.Errorf("command: 加载配置: %w", err)
	}
	return nil
}
