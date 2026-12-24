// Package config 装载模拟器的非生产环境配置与租户账号。
package config

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// DefaultPath 是命令行未指定配置时尝试读取的文件。
const DefaultPath = "/etc/iot/simulator.yaml"

// Config 采用 app、tdx 与网关的既有配置格式。
type Config struct {
	App             app.Config `koanf:"app"`
	OutDir          string     `koanf:"out_dir"`
	CredentialsPath string     `koanf:"credentials_path"`
	Northbound      Northbound `koanf:"northbound"`
	ScriptPools     Pools      `koanf:"script_pools"`
	TDengine        tdx.Config `koanf:"tdengine"`
	MQTT            MQTT       `koanf:"mqtt"`
	Source          struct {
		CIDR string `koanf:"cidr"`
	} `koanf:"source"`
	MemoryLimitBytes int64 `koanf:"memory_limit_bytes"`
}

// Northbound 为 apigw 地址与按别名寻址的应用账号。
type Northbound struct {
	URL      string             `koanf:"url"`
	Accounts map[string]Account `koanf:"accounts"`
}

// Account 的 SecretKey 经 _FILE 注入，配置与运行报告分离。
type Account struct {
	TenantID  string `koanf:"tenant_id"`
	AccessKey string `koanf:"access_key"`
	SecretKey string `koanf:"secret_key" secret:"" json:"-"`
	StorageDB string `koanf:"storage_db"`
}

// Pools 与 processor 使用相同的池名与专属表。
type Pools struct {
	Names     []string          `koanf:"names"`
	Dedicated map[string]string `koanf:"dedicated"`
}

// MQTT 提供接入传输的信任根与安全选项。
type MQTT struct {
	CAPath                 string `koanf:"ca_path" secret:"ca"`
	ServerName             string `koanf:"server_name"`
	AllowInsecureTransport bool   `koanf:"allow_insecure_transport"`
}

// Default 返回开发环境配置，不注入任何口令。
func Default() Config {
	c := Config{
		App:        app.DefaultConfig("simulator"),
		OutDir:     "tmp/load",
		Northbound: Northbound{URL: "http://127.0.0.1:18082"},
		TDengine:   tdx.DefaultConfig(), MemoryLimitBytes: 4 << 30,
	}
	c.CredentialsPath = c.OutDir + "/devices.jsonl"
	c.App.Admin = app.AdminConfig{Addr: "127.0.0.1:19120", EnablePprof: true}
	c.TDengine.User = tdx.ReaderAccount
	c.Source.CIDR = "127.0.64.0/26"
	return c
}

// Load 合并配置与环境变量，secret 文件覆盖对应明文变量。
func Load(path string, opts ...conf.Option) (Config, error) {
	c := Default()
	option := conf.WithFile(path)
	if path == "" || path == DefaultPath {
		option = conf.WithOptionalFile(path)
	}
	options := make([]conf.Option, 0, 2+len(opts))
	options = append(options, option, conf.WithEnvPrefix("IOT_SIMULATOR_"))
	if err := conf.Load(&c, append(options, opts...)...); err != nil {
		return Config{}, err
	}
	return c, nil
}

// Validate 拒绝生产环境和不完整账号。TDengine 连接只由核对命令创建。
func (c Config) Validate() error {
	var errs []error
	errs = append(errs, c.App.Validate(), c.Northbound.validate())
	if c.App.IsProd() {
		errs = append(errs, errors.New("模拟器禁止用于生产环境"))
	}
	if c.OutDir == "" || c.CredentialsPath == "" || c.MemoryLimitBytes <= 0 {
		errs = append(errs, errors.New("必须配置 out_dir、credentials_path 和正的 memory_limit_bytes"))
	}
	if c.App.Admin.Addr != "" {
		host, _, err := net.SplitHostPort(c.App.Admin.Addr)
		if err != nil || host == "" || host == "0.0.0.0" || host == "::" {
			errs = append(errs, errors.New("app.admin.addr 必须绑定明确的本机地址"))
		}
	}
	if c.Source.CIDR != "" {
		p, err := netip.ParsePrefix(c.Source.CIDR)
		if err != nil || p.Addr().IsMulticast() || p.Addr().IsUnspecified() {
			errs = append(errs, errors.New("source.cidr 必须是有效的本机源地址段"))
		}
	}
	if c.TDengine.User != tdx.ReaderAccount {
		errs = append(errs, errors.New("只允许 iot_reader 查询账号"))
	}
	_, err := c.Routes()
	return errors.Join(append(errs, err)...)
}

func (n Northbound) validate() error {
	u, err := url.Parse(n.URL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") || strings.Trim(u.Path, "/") != "" {
		return errors.New("northbound.url 必须是无凭据的网关地址")
	}
	return n.validateAccounts()
}

func (n Northbound) validateAccounts() error {
	if len(n.Accounts) == 0 {
		return errors.New("northbound.accounts 不能为空")
	}
	seen := map[uuid.UUID]bool{}
	for name, a := range n.Accounts {
		if !scenario.ValidAlias(name) {
			return errors.New("northbound.accounts 包含非法别名")
		}
		id, e := idgen.Parse(a.TenantID)
		if e != nil || id == uuid.Nil || id.String() != a.TenantID || seen[id] {
			return fmt.Errorf("账号 %s 的 tenant_id 非法或重复", name)
		}
		seen[id] = true
		db, ok := tdx.LookupDatabase(a.StorageDB)
		if !ok || db.Tier == "" {
			return fmt.Errorf("账号 %s 的 storage_db 不属于设备库", name)
		}
		if _, e = authn.NewAKSKSigner(a.AccessKey, []byte(a.SecretKey), clock.Real()); e != nil {
			return fmt.Errorf("账号 %s 的访问密钥未配置或无效", name)
		}
	}
	return nil
}

// Routes 按真实租户 ID 计算脚本池；没有脚本池约束的场景可不配置池名。
func (c Config) Routes() (map[string]string, error) {
	dedicated := map[uuid.UUID]string{}
	for key, name := range c.ScriptPools.Dedicated {
		id, err := idgen.Parse(key)
		if err != nil {
			return nil, errors.New("script_pools.dedicated 有非法租户 ID")
		}
		dedicated[id] = name
	}
	out := map[string]string{}
	for alias, a := range c.Northbound.Accounts {
		out[alias] = ""
		if len(c.ScriptPools.Names) == 0 && len(dedicated) == 0 {
			continue
		}
		id, err := idgen.Parse(a.TenantID)
		if err != nil {
			return nil, errors.New("账号租户 ID 非法")
		}
		pool, err := scriptclient.RoutePool(c.ScriptPools.Names, dedicated, id)
		if err != nil {
			return nil, err
		}
		out[alias] = pool
	}
	return out, nil
}

// CheckReader 核对专用查询连接。没有查询需求的命令不需要 TDengine 口令。
func (c Config) CheckReader() error {
	if c.App.StrictSecrets() && c.TDengine.Password == "" {
		return errors.New("预发布核对须配置 TDengine 查询口令")
	}
	return c.TDengine.Validate()
}
