package conf

import (
	"errors"
	"slices"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/db"
)

// Migration 是独立迁移作业的最小配置。
type Migration struct {
	App     app.Config    `koanf:"app"`
	Migrate MigrateConfig `koanf:"migrate"`
}

// MigrateConfig 指明主库直连账号及授权时使用的角色。
type MigrateConfig struct {
	db.Config    `koanf:",squash"`
	AppRole      string `koanf:"app_role"`
	PlatformRole string `koanf:"platform_role"`
	WriterRole   string `koanf:"writer_role"`
}

// Validate 防止迁移语句引用未经校验的部署角色。
func (m Migration) Validate() error {
	if m.Migrate.AppRole == m.Migrate.PlatformRole || m.Migrate.WriterRole == m.Migrate.PlatformRole ||
		m.Migrate.WriterRole == m.Migrate.AppRole {
		return errors.New("应用与平台角色必须不同，写入角色须独立")
	}
	return errors.Join(m.App.Validate(), m.Migrate.Validate(),
		db.ValidateIdentifier(m.Migrate.AppRole), db.ValidateIdentifier(m.Migrate.PlatformRole),
		db.ValidateIdentifier(m.Migrate.WriterRole))
}

// IsProd 报告是否仅允许前滚迁移。
func (m Migration) IsProd() bool { return m.App.IsProd() }

// Migration 提取仅用于迁移作业的参数。
func (c Config) Migration() Migration { return Migration{App: c.App, Migrate: c.Migrate} }

// LoadMigration 仅加载进程和迁移参数，避免读取未挂载的服务密钥。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	m := DefaultConfig().Migration()
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate"))
	if err := load(&m, path, opts...); err != nil {
		return Migration{}, err
	}
	return m, nil
}
