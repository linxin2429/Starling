// Package pginit 为每个拥有 PostgreSQL 的服务初始化分库和最小权限账号（PG-01 至 PG-04）。
package pginit

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/linxin2429/Starling/pkg/db"
)

// Config 是单个服务的建库参数。连接串仅包含地址、管理账号和 TLS 选项。
// 各个口令均由对应的 *_FILE 注入，已有角色不需要提供口令。
type Config struct {
	DSN              string `koanf:"dsn" secret:"dsn"`
	Password         string `koanf:"password" secret:"optional"`
	MigratorPassword string `koanf:"migrator_password" secret:"optional"`
	AppPassword      string `koanf:"app_password" secret:"optional"`
	PlatformPassword string `koanf:"platform_password" secret:"optional"`
	ReadOnlyPassword string `koanf:"ro_password" secret:"optional"`
	ImporterPassword string `koanf:"importer_password" secret:"optional"`
}

// ValidateFiles 检查凭据来源。只消费指定文件传入的值，不用驱动的 PGPASSWORD 兜底。
func (c Config) ValidateFiles(fileSet func(string) bool) error {
	for _, k := range []struct{ name, value string }{
		{"PASSWORD", c.Password},
		{"MIGRATOR_PASSWORD", c.MigratorPassword},
		{"APP_PASSWORD", c.AppPassword},
		{"PLATFORM_PASSWORD", c.PlatformPassword},
		{"RO_PASSWORD", c.ReadOnlyPassword},
		{"IMPORTER_PASSWORD", c.ImporterPassword},
	} {
		if k.value != "" && !fileSet(k.name+"_FILE") {
			return fmt.Errorf("pg: %s 必须通过 %s_FILE 提供", k.name, k.name)
		}
	}
	return nil
}

// role 对应 PG-03 的一类账号，三个超时按 PG-42 设置。
type role struct {
	suffix, password, statement, lock, idle string
}

func (c Config) roles(service string) []role {
	roles := []role{
		{"migrator", c.MigratorPassword, "15min", "5s", "60s"},
		{"app", c.AppPassword, "5s", "2s", "30s"},
		{"platform", c.PlatformPassword, "60s", "5s", "60s"},
		{"ro", c.ReadOnlyPassword, "30s", "2s", "30s"},
	}
	if service == "pki" {
		roles = append(roles, role{"importer", c.ImporterPassword, "60s", "5s", "60s"})
	}
	return roles
}

func (c Config) validate(service string, strict bool) (*url.URL, error) {
	switch service {
	case "iam", "product", "device", "pki", "command", "scheduler", "rule",
		"alarm", "notify", "ota", "data", "asset", "edge", "video":
	default:
		return nil, errors.New("pg: --service 必须指定拥有 PostgreSQL 库的服务")
	}
	u, err := parseURL(c.DSN, strict)
	if err != nil {
		return nil, err
	}
	if c.Password == "" {
		return nil, errors.New("pg: 缺少管理账号口令文件")
	}
	if service != "pki" && c.ImporterPassword != "" {
		return nil, errors.New("pg: 只有 pki 使用 importer 角色")
	}
	seen := map[string]bool{c.Password: true}
	for _, r := range c.roles(service) {
		if r.password == "" {
			continue
		}
		if strings.ContainsRune(r.password, 0) || strings.HasPrefix(r.password, "SCRAM-SHA-256$") ||
			(strings.HasPrefix(r.password, "md5") && len(r.password) == 35) {
			return nil, errors.New("pg: 角色口令不能包含零字节或使用预计算的口令摘要")
		}
		if seen[r.password] && strict {
			return nil, errors.New("pg: 预发布与生产要求各账号使用独立口令")
		}
		seen[r.password] = true
	}
	return u, nil
}

func parseURL(dsn string, strict bool) (*url.URL, error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() == "" ||
		u.User.Username() == "" || u.Path != "/postgres" || u.RawPath != "" || u.Fragment != "" {
		return nil, errors.New("pg: dsn 应为 postgres://管理账号@主机:端口/postgres 并显式指定 sslmode")
	}
	params, err := url.ParseQuery(u.RawQuery)
	if _, ok := u.User.Password(); ok || err != nil {
		return nil, errors.New("pg: dsn 禁止内嵌口令或使用非法查询参数")
	}
	if err := validateTLS(params, strict); err != nil {
		return nil, err
	}
	return u, nil
}

func validateTLS(params url.Values, strict bool) error {
	for k, v := range params {
		switch k {
		case "sslmode", "sslrootcert", "sslkey", "sslcert":
			if len(v) != 1 {
				return errors.New("pg: dsn 禁止重复的 TLS 参数")
			}
		default:
			return errors.New("pg: dsn 只允许 TLS 参数")
		}
	}
	if params.Get("sslmode") == "" || strict && params.Get("sslmode") != "verify-full" {
		return errors.New("pg: dsn 必须指定 sslmode，预发布与生产要求 verify-full")
	}
	return nil
}

func (c Config) connection(u url.URL, name string) db.Config {
	u.Path = "/" + name
	cfg := db.DefaultConfig("iotctl-pg-init")
	cfg.DSN, cfg.Password = u.String(), c.Password
	cfg.MaxConns = 1
	cfg.QueryExecMode = db.QueryExecModeExec
	return cfg
}
