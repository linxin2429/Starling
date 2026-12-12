package oss

import (
	"errors"
	"fmt"
	"net/url"
	"time"
)

// 校验和策略（ADR-0013 约定 7）。
const (
	// ChecksumWhenRequired 只在操作要求时计算请求校验和、校验响应校验和（SeaweedFS 等兼容实现需要）。
	ChecksumWhenRequired = "when_required"
	// ChecksumWhenSupported 在操作支持时总是计算与校验（aws-sdk-go-v2 的默认行为，云 S3 可用）。
	ChecksumWhenSupported = "when_supported"
)

// 配置取值范围。
const (
	maxRequestTimeout = 5 * time.Minute
	maxAttemptsLimit  = 10
)

// Config 是对象存储客户端配置，通常内嵌在服务配置的 oss 键下。bucket 不在配置中：
// 服务按用途经 Client.Bucket 取得固定的 bucket（ADR-0013 约定 2）。
type Config struct {
	// Endpoint 为服务端读写使用的内部端点，例如 http://seaweedfs:8333。
	Endpoint string `koanf:"endpoint"`
	// PublicEndpoint 为预签名 URL 使用的对外端点（客户端直接访问）；为空时同 Endpoint。
	PublicEndpoint string `koanf:"public_endpoint"`
	// Region 为签名使用的区域，默认 us-east-1。
	Region string `koanf:"region"`
	// PathStyle 为 true 时使用路径寻址（http://host/bucket/key），SeaweedFS 与 Ceph RGW 需要，默认 true。
	PathStyle bool `koanf:"path_style"`
	// AccessKey 为访问密钥 ID。
	AccessKey string `koanf:"access_key"`
	// SecretKey 为访问密钥，经 *_FILE 注入，生产环境执行密钥检查。
	SecretKey string `koanf:"secret_key" secret:""`
	// Checksum 为校验和策略：when_required（默认）| when_supported。
	Checksum string `koanf:"checksum"`
	// RequestTimeout 为单次 HTTP 请求（含读取响应体）的超时，重试的每次尝试分别计时，默认 10s。
	RequestTimeout time.Duration `koanf:"request_timeout"`
	// MaxAttempts 为每个操作的最大尝试次数（含首次），取值 1～10，默认 3；重试不越过调用方 ctx 的截止时间。
	MaxAttempts int `koanf:"max_attempts"`
}

// DefaultConfig 返回默认配置；endpoint 与凭据需由服务配置覆盖。
func DefaultConfig() Config {
	return Config{
		Region:         "us-east-1",
		PathStyle:      true,
		Checksum:       ChecksumWhenRequired,
		RequestTimeout: 10 * time.Second,
		MaxAttempts:    3,
	}
}

// Validate 校验配置，返回全部问题。
func (c Config) Validate() error {
	var errs []error
	if err := validateEndpoint("oss.endpoint", c.Endpoint); err != nil {
		errs = append(errs, err)
	}
	if c.PublicEndpoint != "" {
		if err := validateEndpoint("oss.public_endpoint", c.PublicEndpoint); err != nil {
			errs = append(errs, err)
		}
	}
	if c.Region == "" {
		errs = append(errs, errors.New("oss.region 不能为空"))
	}
	if c.AccessKey == "" || c.SecretKey == "" {
		errs = append(errs, errors.New("oss.access_key 与 oss.secret_key 不能为空"))
	}
	if c.Checksum != ChecksumWhenRequired && c.Checksum != ChecksumWhenSupported {
		errs = append(errs, fmt.Errorf("oss.checksum 取值 %s | %s，实际为 %q",
			ChecksumWhenRequired, ChecksumWhenSupported, c.Checksum))
	}
	if c.RequestTimeout <= 0 || c.RequestTimeout > maxRequestTimeout {
		errs = append(errs, fmt.Errorf("oss.request_timeout 取值 (0, %s]，实际为 %s", maxRequestTimeout, c.RequestTimeout))
	}
	if c.MaxAttempts < 1 || c.MaxAttempts > maxAttemptsLimit {
		errs = append(errs, fmt.Errorf("oss.max_attempts 取值 1～%d，实际为 %d", maxAttemptsLimit, c.MaxAttempts))
	}
	return errors.Join(errs...)
}

// publicEndpoint 返回预签名使用的端点。
func (c Config) publicEndpoint() string {
	if c.PublicEndpoint != "" {
		return c.PublicEndpoint
	}
	return c.Endpoint
}

// validateEndpoint 要求端点是不带路径、查询与用户信息的 http(s) 绝对 URL。
func validateEndpoint(name, raw string) error {
	if raw == "" {
		return fmt.Errorf("%s 不能为空", name)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s 格式非法", name)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%s 必须是 http(s)://host[:port] 形式", name)
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%s 不能包含用户信息、路径、查询或片段", name)
	}
	return nil
}
