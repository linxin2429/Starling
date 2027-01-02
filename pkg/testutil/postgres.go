//go:build integration

package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Postgres 是测试用的 PostgreSQL 容器（每个测试包启动一次，TEST-26）。
type Postgres struct {
	ctr      *postgres.PostgresContainer
	adminDSN string
	seq      atomic.Int64
}

// PostgresInMemory 把数据目录放在内存盘。dockerd 逐个执行网络操作并同步落盘，测试库大量写磁盘时，
// 其他测试包启停一个容器会从不到 1 秒变成数秒乃至数十秒。限制 WAL 以控制内存，容器停止后数据即丢失。
func PostgresInMemory() testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		return errors.Join(
			testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql/data": "rw"})(req),
			testcontainers.WithCmdArgs("-c", "max_wal_size=256MB")(req),
		)
	}
}

// StartPostgres 启动 PostgreSQL 容器（随机映射端口），等待其可以接受连接。数据只在内存中。
func StartPostgres(ctx context.Context) (*Postgres, error) {
	return StartPostgresWithOptions(ctx)
}

// StartPostgresWithOptions 启动 PostgreSQL 容器并附加自定义选项（如接入共享 Docker 网络）。数据只在内存中。
func StartPostgresWithOptions(ctx context.Context, opts ...testcontainers.ContainerCustomizer) (*Postgres, error) {
	all := make([]testcontainers.ContainerCustomizer, 0, len(opts)+2)
	all = append(all, postgres.BasicWaitStrategies(), PostgresInMemory())
	all = append(all, opts...)
	return startPostgres(ctx, all...)
}

// StartDurablePostgres 在需要测量持久化提交开销的测试中显式开启刷盘。
// 数据目录保留在磁盘上。StartPostgres 关闭 fsync 并把数据放在内存盘。
func StartDurablePostgres(ctx context.Context) (*Postgres, error) {
	return startPostgres(ctx, postgres.BasicWaitStrategies(),
		testcontainers.WithCmd("postgres", "-c", "fsync=on", "-c", "synchronous_commit=on"))
}

func startPostgres(ctx context.Context, opts ...testcontainers.ContainerCustomizer) (*Postgres, error) {
	ctr, err := postgres.Run(ctx, PostgresImage, opts...)
	if err != nil {
		if ctr != nil {
			_ = testcontainers.TerminateContainer(ctr)
		}
		return nil, fmt.Errorf("testutil: 启动 PostgreSQL: %w", err)
	}
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = testcontainers.TerminateContainer(ctr)
		return nil, fmt.Errorf("testutil: 获取连接串: %w", err)
	}
	return &Postgres{ctr: ctr, adminDSN: dsn}, nil
}

// Terminate 停止并删除容器。
func (p *Postgres) Terminate() error {
	return testcontainers.TerminateContainer(p.ctr)
}

// AdminDSN 返回超级用户连接串（只用于建库建角色等测试准备）。
func (p *Postgres) AdminDSN() string { return p.adminDSN }

// AdminDSNFor 返回连接到指定库的超级用户连接串（用于在测试中检查系统目录）。
func (p *Postgres) AdminDSNFor(t testing.TB, database string) string {
	return p.dsnFor(t, "", database)
}

// Database 是一个独立的测试库与四类账号（PG-03）：
//
//   - <库>_migrator：库与全部对象的 owner，NOBYPASSRLS；
//   - <库>_app：非 owner，NOBYPASSRLS，通过默认权限获得 DML；
//   - <库>_platform：非 owner，NOBYPASSRLS，配合平台策略验证 AsPlatform。
//   - <库>_purge：非 owner，NOBYPASSRLS，无默认表授权。
type Database struct {
	// Name 为数据库名，同时是角色名前缀。
	Name string
	// Password 为测试账号共用的随机口令（每次运行随机生成，不入库）。
	Password string
	// MigratorDSN、AppDSN、PlatformDSN 为不含口令的连接串。
	MigratorDSN, AppDSN, PlatformDSN, PurgeDSN string
}

// MigratorRole 返回迁移账号名。
func (d *Database) MigratorRole() string { return d.Name + "_migrator" }

// AppRole 返回应用账号名。
func (d *Database) AppRole() string { return d.Name + "_app" }

// PlatformRole 返回平台账号名。
func (d *Database) PlatformRole() string { return d.Name + "_platform" }

// PurgeRole 返回只删账号名。
func (d *Database) PurgeRole() string { return d.Name + "_purge" }

// NewDatabase 创建独立的测试库与账号，测试结束时删除（TEST-26）。账号级超时与 iotctl pg init 相同（PG-42），
// 运行时连接不下发超时参数，缺少时锁等待没有期限，与部署环境不符。
func (p *Postgres) NewDatabase(t testing.TB) *Database {
	t.Helper()
	d := &Database{Name: fmt.Sprintf("it_%s_%d", randomHex(t, 4), p.seq.Add(1)), Password: randomHex(t, 16)}
	ctx := context.Background()
	admin := p.connect(ctx, t, p.adminDSN)
	defer admin.Close(ctx)
	stmts := []string{
		fmt.Sprintf("CREATE ROLE %s LOGIN NOBYPASSRLS PASSWORD '%s'", d.MigratorRole(), d.Password),
		fmt.Sprintf("CREATE ROLE %s LOGIN NOBYPASSRLS PASSWORD '%s'", d.AppRole(), d.Password),
		fmt.Sprintf("CREATE ROLE %s LOGIN NOBYPASSRLS PASSWORD '%s'", d.PlatformRole(), d.Password),
		fmt.Sprintf("CREATE ROLE %s LOGIN NOINHERIT NOBYPASSRLS PASSWORD '%s'", d.PurgeRole(), d.Password),
		fmt.Sprintf("CREATE DATABASE %s OWNER %s", d.Name, d.MigratorRole()),
		roleTimeouts(d.MigratorRole(), "15min", "5s", "60s"),
		roleTimeouts(d.AppRole(), "5s", "2s", "30s"),
		roleTimeouts(d.PlatformRole(), "60s", "5s", "60s"),
		roleTimeouts(d.PurgeRole(), "10min", "5s", "60s"),
	}
	for _, s := range stmts {
		if _, err := admin.Exec(ctx, s); err != nil {
			t.Fatalf("testutil: 初始化测试库: %v", err)
		}
	}
	t.Cleanup(func() { p.dropDatabase(t, d) })

	inDB := p.connect(ctx, t, p.dsnFor(t, "", d.Name))
	defer inDB.Close(ctx)
	grants := []string{
		fmt.Sprintf("GRANT USAGE ON SCHEMA public TO %s, %s, %s", d.AppRole(), d.PlatformRole(), d.PurgeRole()),
		fmt.Sprintf("ALTER DEFAULT PRIVILEGES FOR ROLE %s IN SCHEMA public "+
			"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %s, %s",
			d.MigratorRole(), d.AppRole(), d.PlatformRole()),
	}
	for _, s := range grants {
		if _, err := inDB.Exec(ctx, s); err != nil {
			t.Fatalf("testutil: 授权: %v", err)
		}
	}
	d.MigratorDSN = p.dsnFor(t, d.MigratorRole(), d.Name)
	d.AppDSN = p.dsnFor(t, d.AppRole(), d.Name)
	d.PlatformDSN = p.dsnFor(t, d.PlatformRole(), d.Name)
	d.PurgeDSN = p.dsnFor(t, d.PurgeRole(), d.Name)
	return d
}

// roleTimeouts 返回设置账号级超时的语句。
func roleTimeouts(role, statement, lock, idle string) string {
	return fmt.Sprintf(`ALTER ROLE %[1]s SET statement_timeout = '%[2]s';
ALTER ROLE %[1]s SET lock_timeout = '%[3]s';
ALTER ROLE %[1]s SET idle_in_transaction_session_timeout = '%[4]s'`, role, statement, lock, idle)
}

func (p *Postgres) dropDatabase(t testing.TB, d *Database) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin := p.connect(ctx, t, p.adminDSN)
	defer admin.Close(ctx)
	for _, s := range []string{
		fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", d.Name),
		fmt.Sprintf("DROP ROLE IF EXISTS %s", d.AppRole()),
		fmt.Sprintf("DROP ROLE IF EXISTS %s", d.PlatformRole()),
		fmt.Sprintf("DROP ROLE IF EXISTS %s", d.PurgeRole()),
		fmt.Sprintf("DROP ROLE IF EXISTS %s", d.MigratorRole()),
	} {
		if _, err := admin.Exec(ctx, s); err != nil {
			t.Errorf("testutil: 清理测试库: %v", err)
		}
	}
}

// dsnFor 基于超级用户连接串替换库名；user 非空时改为该用户且不含口令（口令经 db.Config.Password 传入）。
func (p *Postgres) dsnFor(t testing.TB, user, database string) string {
	t.Helper()
	u, err := url.Parse(p.adminDSN)
	if err != nil {
		t.Fatalf("testutil: 解析连接串: %v", err)
	}
	if user != "" {
		u.User = url.User(user)
	}
	u.Path = "/" + database
	return u.String()
}

func (p *Postgres) connect(ctx context.Context, t testing.TB, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("testutil: 连接 PostgreSQL: %v", err)
	}
	return conn
}

func randomHex(t testing.TB, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("testutil: 生成随机数: %v", err)
	}
	return strings.ToLower(hex.EncodeToString(b))
}
