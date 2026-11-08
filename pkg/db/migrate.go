package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// 迁移子命令（cli 的 migrate 子命令参数）。
const (
	MigrateUp      = "up"
	MigrateUpTo    = "up-to"
	MigrateDown    = "down"
	MigrateDownTo  = "down-to"
	MigrateRedo    = "redo"
	MigrateReset   = "reset"
	MigrateStatus  = "status"
	MigrateVersion = "version"
)

// ErrDestructiveMigration 表示生产模式下请求了回退类迁移（PG-50：生产只前滚）。
var ErrDestructiveMigration = errors.New("db: 生产环境禁止执行 down / down-to / redo / reset，请用新的前滚迁移修复")

// gooseProvider 是 Migrator 使用的 goose.Provider 能力（单元测试可替换为假实现）。
type gooseProvider interface {
	Up(ctx context.Context) ([]*goose.MigrationResult, error)
	UpByOne(ctx context.Context) (*goose.MigrationResult, error)
	UpTo(ctx context.Context, version int64) ([]*goose.MigrationResult, error)
	Down(ctx context.Context) (*goose.MigrationResult, error)
	DownTo(ctx context.Context, version int64) ([]*goose.MigrationResult, error)
	Status(ctx context.Context) ([]*goose.MigrationStatus, error)
	GetDBVersion(ctx context.Context) (int64, error)
	Close() error
}

// Migrator 执行 goose 迁移：迁移文件由服务 embed 后传入，使用 PostgreSQL 会话级 advisory lock
// 防止多个实例并发迁移（PG-49），因此必须直连 PostgreSQL 主库，不能经过 PgBouncer 事务池。
type Migrator struct {
	provider   gooseProvider
	out        io.Writer
	production bool
}

type migratorSettings struct {
	out          io.Writer
	production   bool
	goMigrations []*goose.Migration
	logger       *slog.Logger
}

// MigratorOption 定制 Migrator。
type MigratorOption func(*migratorSettings)

// WithOutput 指定命令输出位置，默认 os.Stdout。
func WithOutput(w io.Writer) MigratorOption { return func(s *migratorSettings) { s.out = w } }

// WithProduction 为 true 时拒绝 down / down-to / redo / reset（通常传入 app.Config.IsProd()）。
func WithProduction(prod bool) MigratorOption {
	return func(s *migratorSettings) { s.production = prod }
}

// WithGoMigrations 附加 Go 迁移（goose.NewGoMigration 构造），例如用 EnableRLS 生成策略。
func WithGoMigrations(ms ...*goose.Migration) MigratorOption {
	return func(s *migratorSettings) { s.goMigrations = append(s.goMigrations, ms...) }
}

// WithMigrationLogger 指定 goose 的日志器；默认不输出 goose 内部日志。
func WithMigrationLogger(l *slog.Logger) MigratorOption {
	return func(s *migratorSettings) { s.logger = l }
}

// DefaultMigrateConfig 返回迁移连接的默认配置：超时取 <svc>_migrator 账号的建议值（PG-42）。
func DefaultMigrateConfig(applicationName string) Config {
	c := DefaultConfig(applicationName + "-migrate")
	c.MaxConns = 2
	c.StatementTimeout = 15 * time.Minute
	c.LockTimeout = 5 * time.Second
	c.IdleInTxTimeout = time.Minute
	c.TxMaxRetries = 0
	return c
}

// OpenMigrator 按连接配置（迁移账号、直连主库）打开数据库并创建 Migrator，Close 时关闭连接。
func OpenMigrator(cfg Config, fsys fs.FS, opts ...MigratorOption) (*Migrator, error) {
	pc, err := cfg.poolConfig()
	if err != nil {
		return nil, err
	}
	sqlDB := stdlib.OpenDB(*pc.ConnConfig)
	sqlDB.SetMaxOpenConns(int(cfg.MaxConns))
	m, err := NewMigrator(sqlDB, fsys, opts...)
	if err != nil {
		return nil, errors.Join(err, sqlDB.Close())
	}
	return m, nil
}

// NewMigrator 基于已打开的 *sql.DB 创建 Migrator；fsys 的根目录直接包含 *.sql 迁移文件
// （embed 时用 fs.Sub 取出 migrations 子目录）。Migrator.Close 会关闭 db。
func NewMigrator(db *sql.DB, fsys fs.FS, opts ...MigratorOption) (*Migrator, error) {
	s := migratorSettings{out: os.Stdout}
	for _, o := range opts {
		o(&s)
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return nil, fmt.Errorf("db: 创建迁移锁: %w", err)
	}
	popts := []goose.ProviderOption{
		goose.WithSessionLocker(locker),
		goose.WithDisableGlobalRegistry(true),
		goose.WithGoMigrations(s.goMigrations...),
	}
	if s.logger != nil {
		popts = append(popts, goose.WithSlog(s.logger))
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, fsys, popts...)
	if err != nil {
		return nil, fmt.Errorf("db: 创建迁移器: %w", err)
	}
	return &Migrator{provider: p, out: s.out, production: s.production}, nil
}

// Close 释放迁移器并关闭数据库连接。
func (m *Migrator) Close() error {
	if err := m.provider.Close(); err != nil {
		return fmt.Errorf("db: 关闭迁移器: %w", err)
	}
	return nil
}

// Run 执行迁移子命令：up | up-to <版本> | down | down-to <版本> | redo | reset | status | version。
func (m *Migrator) Run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("db: 缺少迁移子命令（up | up-to | down | down-to | redo | reset | status | version）")
	}
	cmd, rest := args[0], args[1:]
	if err := checkArgs(cmd, rest); err != nil {
		return err
	}
	if m.production && isDestructive(cmd) {
		return ErrDestructiveMigration
	}
	return m.dispatch(ctx, cmd, rest)
}

// dispatch 执行已校验过参数的子命令。
func (m *Migrator) dispatch(ctx context.Context, cmd string, rest []string) error {
	switch cmd {
	case MigrateUp:
		res, err := m.provider.Up(ctx)
		return m.report(res, err)
	case MigrateUpTo, MigrateDownTo:
		if len(rest) != 1 {
			return fmt.Errorf("db: 迁移子命令 %s 需要版本号参数", cmd)
		}
		v, err := parseVersion(rest[0])
		if err != nil {
			return err
		}
		var res []*goose.MigrationResult
		if cmd == MigrateUpTo {
			res, err = m.provider.UpTo(ctx, v)
		} else {
			res, err = m.provider.DownTo(ctx, v)
		}
		return m.report(res, err)
	case MigrateDown:
		res, err := m.provider.Down(ctx)
		return m.reportOne(res, err)
	case MigrateRedo:
		return m.redo(ctx)
	case MigrateReset:
		res, err := m.provider.DownTo(ctx, 0)
		return m.report(res, err)
	case MigrateStatus:
		return m.status(ctx)
	default: // MigrateVersion，checkArgs 已排除未知命令
		v, err := m.provider.GetDBVersion(ctx)
		if err != nil {
			return fmt.Errorf("db: 查询迁移版本: %w", err)
		}
		_, err = fmt.Fprintf(m.out, "当前版本：%d\n", v)
		return err
	}
}

// checkArgs 校验子命令与参数个数。
func checkArgs(cmd string, rest []string) error {
	want := 0
	switch cmd {
	case MigrateUpTo, MigrateDownTo:
		want = 1
	case MigrateUp, MigrateDown, MigrateRedo, MigrateReset, MigrateStatus, MigrateVersion:
	default:
		return fmt.Errorf("db: 未知的迁移子命令 %q", cmd)
	}
	if len(rest) != want {
		return fmt.Errorf("db: 迁移子命令 %s 需要 %d 个参数，实际为 %d", cmd, want, len(rest))
	}
	return nil
}

func isDestructive(cmd string) bool {
	return cmd == MigrateDown || cmd == MigrateDownTo || cmd == MigrateRedo || cmd == MigrateReset
}

func parseVersion(s string) (int64, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("db: 迁移版本号非法：%q", s)
	}
	return v, nil
}

// redo 回退最近一次迁移后重新执行它。
func (m *Migrator) redo(ctx context.Context) error {
	down, err := m.provider.Down(ctx)
	if err := m.reportOne(down, err); err != nil {
		return err
	}
	up, err := m.provider.UpByOne(ctx)
	return m.reportOne(up, err)
}

// status 输出每个迁移的状态。
func (m *Migrator) status(ctx context.Context) error {
	sts, err := m.provider.Status(ctx)
	if err != nil {
		return fmt.Errorf("db: 查询迁移状态: %w", err)
	}
	if _, err := fmt.Fprintf(m.out, "%-8s %-25s %s\n", "状态", "执行时间", "迁移"); err != nil {
		return err
	}
	for _, st := range sts {
		at := "-"
		if !st.AppliedAt.IsZero() {
			at = st.AppliedAt.UTC().Format(time.RFC3339)
		}
		if _, err := fmt.Fprintf(m.out, "%-8s %-25s %s\n", st.State, at, sourceName(st.Source)); err != nil {
			return err
		}
	}
	return nil
}

// reportOne 输出单个迁移结果；没有可回退或可执行的迁移时给出提示而不报错。
func (m *Migrator) reportOne(res *goose.MigrationResult, err error) error {
	if errors.Is(err, goose.ErrNoNextVersion) {
		_, werr := fmt.Fprintln(m.out, "没有可执行的迁移")
		return werr
	}
	var list []*goose.MigrationResult
	if res != nil {
		list = append(list, res)
	}
	return m.report(list, err)
}

// report 输出迁移结果列表并返回错误（部分成功时先输出已成功的部分）。
func (m *Migrator) report(res []*goose.MigrationResult, err error) error {
	var partial *goose.PartialError
	if errors.As(err, &partial) {
		res = append(append([]*goose.MigrationResult(nil), partial.Applied...), partial.Failed)
	}
	if len(res) == 0 && err == nil {
		_, werr := fmt.Fprintln(m.out, "没有可执行的迁移")
		return werr
	}
	for _, r := range res {
		if r == nil {
			continue
		}
		status := "OK"
		if r.Error != nil {
			status = "FAILED"
		}
		if _, werr := fmt.Fprintf(m.out, "%-6s %-4s %s (%s)\n", status, r.Direction, sourceName(r.Source),
			r.Duration.Round(time.Millisecond)); werr != nil {
			return werr
		}
	}
	if err != nil {
		return fmt.Errorf("db: 执行迁移: %w", err)
	}
	return nil
}

func sourceName(s *goose.Source) string {
	if s == nil {
		return "-"
	}
	if s.Path != "" {
		return s.Path
	}
	return strconv.FormatInt(s.Version, 10)
}

// MigrateFunc 返回可直接赋给 cli.Spec.Migrate 的函数：load 按配置文件加载迁移连接配置与是否生产环境，
// fsys 为嵌入的迁移文件。
//
//	cli.Spec{Migrate: db.MigrateFunc(migrations.FS, func(file string) (db.Config, bool, error) {
//		cfg, err := conf.Load(file)
//		return cfg.Migrate, cfg.App.IsProd(), err
//	})}
func MigrateFunc(fsys fs.FS, load func(configFile string) (cfg Config, production bool, err error),
	opts ...MigratorOption,
) func(ctx context.Context, configFile string, args []string) error {
	return func(ctx context.Context, configFile string, args []string) (err error) {
		cfg, prod, err := load(configFile)
		if err != nil {
			return fmt.Errorf("db: 加载迁移配置: %w", err)
		}
		m, err := OpenMigrator(cfg, fsys, append([]MigratorOption{WithProduction(prod)}, opts...)...)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, m.Close()) }()
		return m.Run(ctx, args)
	}
}
