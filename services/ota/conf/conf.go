// Package conf 加载 OTA 服务和独立迁移作业的配置。
package conf

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/purge"
)

// Name 是服务名，EnvPrefix 是环境变量前缀。
const (
	Name      = "ota"
	EnvPrefix = "IOT_OTA_"
)

// Config 只含服务运行期配置，不读取迁移凭据。
type Config struct {
	App          app.Config         `koanf:"app"`
	GRPC         grpcx.ServerConfig `koanf:"grpc"`
	DB           db.Config          `koanf:"db"`
	DBPlatform   db.Config          `koanf:"db_platform"`
	Purge        purge.Config       `koanf:"purge"`
	NATS         mq.Config          `koanf:"nats"`
	Leader       leader.Config      `koanf:"leader"`
	Outbox       outbox.RelayConfig `koanf:"outbox"`
	ServiceToken KeySet             `koanf:"service_token"`
	Signing      KeySet             `koanf:"signing"`
}

// Migration 只读取进程与迁移配置。
type Migration struct {
	App     app.Config `koanf:"app"`
	Migrate struct {
		db.Config    `koanf:",squash"`
		AppRole      string `koanf:"app_role"`
		PlatformRole string `koanf:"platform_role"`
	} `koanf:"migrate"`
}

// KeySet 按 kid 定位一组 Ed25519 密钥。
type KeySet struct {
	Active string         `koanf:"active"`
	Keys   map[string]Key `koanf:"keys"`
}

// Key 的私钥用 PKCS#8，公钥用 PKIX。轮换中的固件密钥可以只公布公钥。
type Key struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
	PublicKey  string `koanf:"public_key" secret:"optional"`
}

var kidPattern = regexp.MustCompile(`^[a-z0-9]{1,32}$`)

func (k Key) publicKey(kid string) (authn.PublicKey, error) {
	if k.PrivateKey == "" {
		return authn.ParsePublicKeyPEM(kid, []byte(k.PublicKey))
	}
	private, err := authn.ParseSigningKeyPEM(kid, []byte(k.PrivateKey))
	if err != nil {
		return authn.PublicKey{}, err
	}
	derived := private.Public()
	if k.PublicKey != "" {
		pub, err := authn.ParsePublicKeyPEM(kid, []byte(k.PublicKey))
		if err != nil {
			return authn.PublicKey{}, err
		}
		if !derived.Key.Equal(pub.Key) {
			return authn.PublicKey{}, errors.New("公私钥不匹配")
		}
	}
	return derived, nil
}

func (c Config) validateKeys() error {
	// 比较解析出的密钥，防止仅以不同 kid 或 PEM 换行重用服务身份签名密钥。
	seen := make(map[string]string)
	for _, group := range []struct {
		name string
		set  KeySet
	}{{"service_token", c.ServiceToken}, {"signing", c.Signing}} {
		if group.set.Keys[group.set.Active].PrivateKey == "" {
			return fmt.Errorf("%s.active 必须指向含私钥的密钥", group.name)
		}
		for kid, key := range group.set.Keys {
			if !kidPattern.MatchString(kid) {
				return fmt.Errorf("%s 的 kid 须为 1～32 位小写字母或数字", group.name)
			}
			pub, err := key.publicKey(kid)
			if err != nil {
				return fmt.Errorf("%s.keys.%s: %w", group.name, kid, err)
			}
			id := authn.Thumbprint(pub.Key)
			if prior, ok := seen[id]; ok && prior != group.name {
				return errors.New("固件密钥不得与服务身份密钥共用")
			}
			seen[id] = group.name
		}
	}
	return nil
}

// Validate 校验连接权限与运行期密钥。
func (c Config) Validate() error {
	if c.DB.AllowPlatform || !c.DBPlatform.AllowPlatform {
		return errors.New("仅 db_platform 必须开启平台模式")
	}
	if c.GRPC.Addr == "" || c.NATS.User == "" || c.NATS.Password == "" {
		return errors.New("grpc.addr、nats.user、nats.password 不能为空")
	}
	if c.Outbox.InboxRetention >= 0 {
		return errors.New("OTA 不建 inbox 表，outbox.inbox_retention 必须为负")
	}
	return errors.Join(c.App.Validate(), c.DB.Validate(), c.DBPlatform.Validate(),
		c.NATS.Validate(), c.Outbox.Validate(), c.Leader.Validate(), c.validateKeys())
}

// Validate 在运行迁移前检查数据库角色。
func (m Migration) Validate() error {
	if m.Migrate.AppRole == m.Migrate.PlatformRole {
		return errors.New("迁移的应用和平台角色必须不同")
	}
	return errors.Join(m.App.Validate(), m.Migrate.Validate(),
		db.ValidateIdentifier(m.Migrate.AppRole), db.ValidateIdentifier(m.Migrate.PlatformRole))
}

// LoadConfig 加载服务配置。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	c := Config{
		App: app.DefaultConfig(Name), GRPC: grpcx.DefaultServerConfig(), DB: db.DefaultConfig(Name),
		DBPlatform: db.DefaultConfig(Name + "-platform"), NATS: mq.DefaultConfig(),
	}
	c.DB.MaxConns, c.DBPlatform.MaxConns = 16, 2
	c.DBPlatform.AllowPlatform = true
	c.NATS.Name, c.NATS.User = Name, Name
	c.Outbox.InboxRetention = -time.Second
	c.App.Shutdown.Timeout = 120 * time.Second
	sections := conf.WithEnvSections("app", "grpc", "db", "db_platform", "purge", "nats",
		"leader", "outbox", "service_token", "signing")
	err := load(&c, path, append(opts, sections))
	if err != nil {
		return Config{}, err
	}
	return c, nil
}

// LoadMigration 独立作业不挂载运行期签名材料。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	m := Migration{App: app.DefaultConfig(Name)}
	m.Migrate.Config = db.DefaultMigrateConfig(Name)
	m.Migrate.AppRole, m.Migrate.PlatformRole = "ota_app", "ota_platform"
	if err := load(&m, path, append(opts, conf.WithEnvSections("app", "migrate"))); err != nil {
		return Migration{}, err
	}
	return m, nil
}

func load(target any, path string, opts []conf.Option) error {
	policy := conf.SecretPolicy{DenySHA256: []string{
		"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD
		"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD
		"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD
	}}
	options := make([]conf.Option, 0, len(opts)+3)
	options = append(options, conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix), conf.WithSecretPolicy(policy))
	return conf.Load(target, append(options, opts...)...)
}
