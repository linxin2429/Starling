package app

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/otelx"
)

// 运行环境。
const (
	EnvDev     = "dev"
	EnvTest    = "test"
	EnvStaging = "staging"
	EnvProd    = "prod"
)

// Config 是所有服务共用的进程级配置，通常内嵌在服务配置的 app 字段下。
type Config struct {
	// Name 为服务名（如 device），用于日志、指标与追踪的 service 字段。
	Name string `koanf:"name"`
	// Env 为运行环境：dev | test | staging | prod。
	Env string `koanf:"env"`
	// DevSecretSHA256 为部署时追加的开发材料指纹清单，由 *_FILE 注入。
	DevSecretSHA256 conf.Fingerprints `koanf:"dev_secret_sha256"`
	// InstanceID 为实例标识，默认取主机名（K8s 中即 Pod 名）。
	InstanceID string `koanf:"instance_id"`
	// Log 为日志配置。
	Log log.Config `koanf:"log"`
	// Telemetry 为追踪配置。
	Telemetry otelx.Config `koanf:"telemetry"`
	// Admin 为管理端口配置。
	Admin AdminConfig `koanf:"admin"`
	// Shutdown 为优雅退出配置。
	Shutdown ShutdownConfig `koanf:"shutdown"`
}

// AdminConfig 为管理端口配置。管理端口只在集群内暴露，不经 Ingress 对外。
type AdminConfig struct {
	// Addr 为监听地址，默认 :9090；为空则不启动管理端口。
	Addr string `koanf:"addr"`
	// EnablePprof 为 true 时暴露 /debug/pprof（生产环境建议关闭，排障时临时开启）。
	EnablePprof bool `koanf:"enable_pprof"`
}

// ShutdownConfig 为优雅退出配置。
type ShutdownConfig struct {
	// DrainDelay 为收到退出信号后、停止组件前的等待时长，用于负载均衡摘流，默认 5s。
	DrainDelay time.Duration `koanf:"drain_delay"`
	// Timeout 为组件退出与资源清理的总超时，默认 30s。
	Timeout time.Duration `koanf:"timeout"`
}

// DefaultConfig 返回服务的默认进程配置。
func DefaultConfig(name string) Config {
	host, _ := os.Hostname()
	return Config{
		Name:       name,
		Env:        EnvDev,
		InstanceID: host,
		Log:        log.Config{Level: "info", Format: "json", Sampling: log.DefaultSampling()},
		Telemetry:  otelx.Config{Enabled: false, SampleRatio: 0.1, ExportTimeout: 10 * time.Second},
		Admin:      AdminConfig{Addr: ":9090"},
		Shutdown:   ShutdownConfig{DrainDelay: 5 * time.Second, Timeout: 30 * time.Second},
	}
}

// IsProd 表示是否为生产环境。
func (c Config) IsProd() bool { return c.Env == EnvProd }

// StrictSecrets 表示预发布和生产环境均应拒绝开发凭据，不改变其他生产环境开关。
func (c Config) StrictSecrets() bool { return c.Env == EnvStaging || c.IsProd() }

// Validate 校验配置。
func (c Config) Validate() error {
	var errs []error
	if c.Name == "" {
		errs = append(errs, errors.New("app.name 不能为空"))
	}
	switch c.Env {
	case EnvDev, EnvTest, EnvStaging, EnvProd:
	default:
		errs = append(errs, fmt.Errorf("app.env 取值非法：%q（应为 dev/test/staging/prod）", c.Env))
	}
	if c.Shutdown.DrainDelay < 0 || c.Shutdown.Timeout <= 0 {
		errs = append(errs, errors.New("app.shutdown 配置非法：drain_delay 不能为负，timeout 必须为正"))
	}
	if err := c.Log.Validate(); err != nil {
		errs = append(errs, err)
	}
	if err := c.Telemetry.Validate(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
