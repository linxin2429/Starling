//go:build integration

// Package testutil 是 command 集成测试的辅助（只在 -tags integration 下编译）：在独立测试库上执行全部迁移，
// 打开与生产一致的连接池，并提供内部主体令牌的签发方（模拟 apigw 与下游服务）。
package testutil

import (
	"io"
	"testing"
	"time"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/command/internal/data/migrations"
)

// DB 是迁移完成的测试库及其连接池。
type DB struct {
	// Database 为测试库与三类账号。
	Database *pkgtestutil.Database
	// App 为运行时连接（<库>_app，受 RLS 约束）。
	App *db.DB
	// Platform 为平台账号连接（AllowPlatform）。
	Platform *db.DB
	// Migrator 为表 owner 连接（不受 RLS 约束，用于准备与核对数据）。
	Migrator *db.DB
	// Roles 为迁移使用的角色名。
	Roles migrations.Roles
}

// Config 返回指定账号的连接配置。
func Config(dsn, password string, mutate func(*db.Config)) db.Config {
	c := db.DefaultConfig("command-it")
	c.DSN, c.Password, c.MaxConns = dsn, password, 8
	c.StatementTimeout, c.LockTimeout, c.IdleInTxTimeout = 30*time.Second, 10*time.Second, time.Minute
	if mutate != nil {
		mutate(&c)
	}
	return c
}

// Migrate 在测试库上执行全部迁移（含 Go 迁移）。
func Migrate(t *testing.T, d *pkgtestutil.Database) migrations.Roles {
	t.Helper()
	roles := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()}
	gm, err := migrations.GoMigrations(roles)
	if err != nil {
		t.Fatal(err)
	}
	m, err := db.OpenMigrator(Config(d.MigratorDSN, d.Password, nil), migrations.FS, db.WithGoMigrations(gm...),
		db.WithOutput(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()
	if err := m.Run(t.Context(), []string{db.MigrateUp}); err != nil {
		t.Fatalf("迁移失败: %v", err)
	}
	return roles
}

// NewDB 创建独立测试库，执行全部迁移，返回连接池（测试结束时关闭）。
func NewDB(t *testing.T, pg *pkgtestutil.Postgres, clk clock.Clock) *DB {
	t.Helper()
	d := pg.NewDatabase(t)
	out := &DB{Database: d, Roles: Migrate(t, d)}
	open := func(name string, cfg db.Config) *db.DB {
		pool, err := db.Open(t.Context(), cfg, db.WithName(name), db.WithClock(clk))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	out.App = open("app", Config(d.AppDSN, d.Password, nil))
	out.Platform = open("platform", Config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true }))
	out.Migrator = open("migrator", Config(d.MigratorDSN, d.Password, nil))
	specs := migrations.PartitionSpecs(out.Roles, 30*24*time.Hour, 90*24*time.Hour, out.Platform)
	pm, err := db.NewPartman(out.Migrator, specs, db.WithPartmanClock(clk))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pm.Maintain(t.Context()); err != nil {
		t.Fatal(err)
	}
	return out
}

// Signer 是一个内部主体令牌签发方（测试中模拟 apigw 与下游服务，ADR-0027）。
type Signer struct {
	// Key 为签名密钥（kid 为 JWK 指纹）。
	Key authn.SigningKey
	// Verifier 为在 command 的 principal_token.keys 中登记的公钥与签发策略。
	Verifier authn.VerifierKeyConfig
	issuer   *authn.PrincipalTokenIssuer
}

// NewSigner 创建签发方：service 为登记的服务名，types 为允许签发的主体类型（user / app / service），
// audience 为令牌受众（发往 command 为 iot-internal）。
func NewSigner(t *testing.T, service string, types []string, audience string) *Signer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	if err != nil {
		t.Fatal(err)
	}
	ks, err := authn.NewKeySet(&k)
	if err != nil {
		t.Fatal(err)
	}
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = audience
	iss, err := authn.NewPrincipalTokenIssuer(cfg, ks, clock.Real(), idgen.V7{})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	if err != nil {
		t.Fatal(err)
	}
	return &Signer{
		Key: k, issuer: iss,
		Verifier: authn.VerifierKeyConfig{PublicKey: string(pub), Service: service, PrincipalTypes: types},
	}
}

// Token 为主体 p 签发内部主体令牌。
func (s *Signer) Token(t *testing.T, p *principal.Principal) string {
	t.Helper()
	tok, _, err := s.issuer.Issue(p)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}
