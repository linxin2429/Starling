package oss

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validConfig() Config {
	c := DefaultConfig()
	c.Endpoint = "http://seaweedfs:8333"
	c.AccessKey, c.SecretKey = "ak", "sk"
	return c
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{name: "默认值加端点与凭据", mutate: func(*Config) {}},
		{name: "对外端点", mutate: func(c *Config) { c.PublicEndpoint = "https://s3.example.com/" }},
		{name: "when_supported", mutate: func(c *Config) { c.Checksum = ChecksumWhenSupported }},
		{name: "缺少端点", mutate: func(c *Config) { c.Endpoint = "" }, wantErr: "oss.endpoint 不能为空"},
		{name: "端点不是 http", mutate: func(c *Config) { c.Endpoint = "ftp://x" }, wantErr: "http(s)://host"},
		{name: "端点无法解析", mutate: func(c *Config) { c.Endpoint = "http://[::1" }, wantErr: "格式非法"},
		{name: "端点带路径", mutate: func(c *Config) { c.Endpoint = "http://x/bucket" }, wantErr: "不能包含"},
		{name: "端点带口令", mutate: func(c *Config) { c.Endpoint = "http://u:p@x" }, wantErr: "不能包含"},
		{name: "对外端点带查询", mutate: func(c *Config) { c.PublicEndpoint = "http://x?a=1" }, wantErr: "public_endpoint"},
		{name: "缺少区域", mutate: func(c *Config) { c.Region = "" }, wantErr: "oss.region"},
		{name: "缺少凭据", mutate: func(c *Config) { c.SecretKey = "" }, wantErr: "secret_key"},
		{name: "校验和策略", mutate: func(c *Config) { c.Checksum = "always" }, wantErr: "oss.checksum"},
		{name: "超时为 0", mutate: func(c *Config) { c.RequestTimeout = 0 }, wantErr: "request_timeout"},
		{name: "超时过长", mutate: func(c *Config) { c.RequestTimeout = time.Hour }, wantErr: "request_timeout"},
		{name: "尝试次数为 0", mutate: func(c *Config) { c.MaxAttempts = 0 }, wantErr: "max_attempts"},
		{name: "尝试次数过多", mutate: func(c *Config) { c.MaxAttempts = 11 }, wantErr: "max_attempts"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig()
			tt.mutate(&c)
			err := c.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestDefaultConfig(t *testing.T) {
	t.Parallel()
	c := DefaultConfig()
	assert.True(t, c.PathStyle)
	assert.Equal(t, "us-east-1", c.Region)
	assert.Equal(t, ChecksumWhenRequired, c.Checksum)
	assert.Equal(t, 10*time.Second, c.RequestTimeout)
	assert.Equal(t, 3, c.MaxAttempts)
	c.Endpoint = "http://internal:8333"
	assert.Equal(t, "http://internal:8333", c.publicEndpoint(), "未配置对外端点时同内部端点")
	c.PublicEndpoint = "https://public"
	assert.Equal(t, "https://public", c.publicEndpoint())
}
