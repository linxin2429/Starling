// Package pginit 为每个拥有 PostgreSQL 的服务初始化分库和最小权限账号（PG-01 至 PG-04）。
package pginit

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/linxin2429/Starling/apps/iotctl/internal/pgconn"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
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
	PurgePassword    string `koanf:"purge_password" secret:"optional"` // 首次创建清理账号时必填，已有账号保留原口令。
	ImporterPassword string `koanf:"importer_password" secret:"optional"`
	SinkGroup        string `koanf:"sink_group"`
	SinkPassword     string `koanf:"sink_password" secret:"optional"`
	WriterPassword   string `koanf:"writer_password" secret:"optional"`
}

// ValidateFiles 检查凭据来源。只消费指定文件传入的值，不用驱动的 PGPASSWORD 兜底。
func (c Config) ValidateFiles(fileSet func(string) bool) error {
	for _, k := range []struct{ name, value string }{
		{"PASSWORD", c.Password},
		{"MIGRATOR_PASSWORD", c.MigratorPassword},
		{"APP_PASSWORD", c.AppPassword},
		{"PLATFORM_PASSWORD", c.PlatformPassword},
		{"RO_PASSWORD", c.ReadOnlyPassword},
		{"PURGE_PASSWORD", c.PurgePassword},
		{"IMPORTER_PASSWORD", c.ImporterPassword},
		{"SINK_PASSWORD", c.SinkPassword},
		{"WRITER_PASSWORD", c.WriterPassword},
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

func hasPurgeRole(service string) bool {
	switch service {
	case "iam", "product", "device", "pki", "command", "scheduler", "rule", "alarm", "notify", "ota", "data":
		return true
	}
	return false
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
	if service == "rule" && c.SinkGroup != "" {
		suffix := "sink_" + strings.ReplaceAll(c.SinkGroup, "-", "_")
		roles = append(roles, role{suffix, c.SinkPassword, "5s", "2s", "30s"})
	}
	if service == "data" {
		roles = append(roles, role{"writer_app", c.WriterPassword, "5s", "2s", "30s"})
	}
	if hasPurgeRole(service) {
		roles = append(roles, role{"purge", c.PurgePassword, "10min", "5s", "60s"})
	}
	return roles
}

func (c Config) validate(service string, strict bool) (*url.URL, error) {
	if !hasPurgeRole(service) && service != "asset" && service != "edge" && service != "video" {
		return nil, errors.New("pg: --service 必须指定拥有 PostgreSQL 库的服务")
	}
	u, err := parseURL(c.DSN, strict)
	if err != nil {
		return nil, err
	}
	if c.Password == "" {
		return nil, errors.New("pg: 缺少管理账号口令文件")
	}
	if err := c.validateRoles(service, strict); err != nil {
		return nil, err
	}
	return u, nil
}

func (c Config) validateRoles(service string, strict bool) error {
	if !hasPurgeRole(service) && c.PurgePassword != "" {
		return errors.New("pg: 此服务没有清理账号")
	}
	if service != "pki" && c.ImporterPassword != "" {
		return errors.New("pg: 只有 pki 使用 importer 角色")
	}
	if service != "data" && c.WriterPassword != "" {
		return errors.New("pg: 只有 data 使用独立 writer 角色")
	}
	if c.SinkGroup != "" || c.SinkPassword != "" {
		if service != "rule" || !mq.ValidSinkGroup(c.SinkGroup) {
			return errors.New("pg: 转发角色只用于 rule 且必须指定合法的 sink_group")
		}
	}
	return c.checkPasswords(service, strict)
}

func (c Config) checkPasswords(service string, strict bool) error {
	seen := map[string]bool{c.Password: true}
	for _, r := range c.roles(service) {
		if r.password == "" {
			continue
		}
		if strings.ContainsRune(r.password, 0) || strings.HasPrefix(r.password, "SCRAM-SHA-256$") ||
			(strings.HasPrefix(r.password, "md5") && len(r.password) == 35) {
			return errors.New("pg: 角色口令不能包含零字节或使用预计算的口令摘要")
		}
		if seen[r.password] && strict {
			return errors.New("pg: 预发布与生产要求各账号使用独立口令")
		}
		seen[r.password] = true
	}
	return nil
}

func parseURL(dsn string, strict bool) (*url.URL, error) {
	return pgconn.ParseURL(dsn, "postgres", strict)
}

func (c Config) connection(u url.URL, name string) db.Config {
	u.Path = "/" + name
	cfg := db.DefaultConfig("iotctl-pg-init")
	cfg.DSN, cfg.Password = u.String(), c.Password
	cfg.MaxConns = 1
	// 管理账号没有 PG-42 的账号级超时，直连主库时由连接显式设置，遇到锁冲突尽快失败。
	cfg.StatementTimeout, cfg.LockTimeout, cfg.IdleInTxTimeout = 5*time.Second, 2*time.Second, 30*time.Second
	cfg.QueryExecMode = db.QueryExecModeExec
	return cfg
}
