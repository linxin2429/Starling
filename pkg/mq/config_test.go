package mq

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestConfigValidate(t *testing.T) {
	t.Parallel()
	valid := func(mut func(*Config)) Config {
		c := DefaultConfig()
		c.Servers = []string{"nats://127.0.0.1:4222"}
		mut(&c)
		return c
	}
	tests := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{"默认值合法", valid(func(*Config) {}), ""},
		{"零值时长使用默认值", valid(func(c *Config) { c.ConnectTimeout, c.Partitions = 0, 0 }), ""},
		{"servers 为空", valid(func(c *Config) { c.Servers = nil }), "servers 不能为空"},
		{"servers 含空地址", valid(func(c *Config) { c.Servers = []string{""} }), "空地址"},
		{"nkey 与 creds 同时配置", valid(func(c *Config) { c.NKeySeed, c.CredsPath = "SU", "/x" }), "二选一"},
		{"token 与 user 同时配置", valid(func(c *Config) { c.Token, c.User = "t", "u" }), "token"},
		{"只有口令", valid(func(c *Config) { c.Password = "p" }), "nats.user"},
		{"证书与私钥不成对", valid(func(c *Config) { c.TLS.CertPath = "/c" }), "同时配置"},
		{"负时长", valid(func(c *Config) { c.DrainTimeout = -time.Second }), "drain_timeout"},
		{"异步发布不限时", valid(func(c *Config) { c.AsyncPublishTimeout = 0 }), ""},
		{"异步发布负时长", valid(func(c *Config) { c.AsyncPublishTimeout = -1 }), "async_publish_timeout"},
		{"负数量", valid(func(c *Config) { c.MaxPingsOut = -1 }), "max_pings_out"},
		{"分区数越界", valid(func(c *Config) { c.Partitions = 2000 }), "partitions"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestConfigWithDefaults(t *testing.T) {
	t.Parallel()
	got := Config{Servers: []string{"x"}}.withDefaults()
	want := DefaultConfig()
	want.Servers = []string{"x"}
	assert.Equal(t, 5*time.Second, want.AsyncPublishTimeout)
	want.AsyncPublishTimeout = 0 // 显式 0 表示不限时
	assert.Equal(t, want, got)
}

func TestErrorsAndBackoff(t *testing.T) {
	t.Parallel()
	base := errors.New("boom")
	require.NoError(t, Permanent(nil))
	require.NoError(t, Retry(nil, time.Second))

	p := Permanent(base)
	assert.True(t, IsPermanent(p))
	assert.ErrorIs(t, p, base)
	assert.Contains(t, p.Error(), "permanent")
	assert.False(t, IsPermanent(base))

	r := Retry(base, -time.Second)
	d, ok := RetryDelay(r)
	assert.True(t, ok)
	assert.Zero(t, d)
	assert.ErrorIs(t, r, base)
	assert.Contains(t, r.Error(), "retry after")
	_, ok = RetryDelay(base)
	assert.False(t, ok)

	b := Backoff{Base: time.Second, Max: 10 * time.Second, jitter: func(n int64) int64 { return n - 1 }}
	tests := []struct {
		delivered uint64
		want      time.Duration
	}{
		{1, time.Second},       // 上限：base
		{2, 2 * time.Second},   // 2·base
		{3, 4 * time.Second},   // 4·base
		{10, 10 * time.Second}, // 封顶
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, b.Delay(tt.delivered), "delivered=%d", tt.delivered)
	}
	low := Backoff{Base: time.Second, Max: time.Second, jitter: func(int64) int64 { return 0 }}
	assert.Equal(t, 500*time.Millisecond, low.Delay(1), "抖动下界为一半")

	def := Backoff{}
	for range 100 {
		got := def.Delay(30)
		assert.GreaterOrEqual(t, got, 150*time.Second)
		assert.LessOrEqual(t, got, 5*time.Minute)
	}
	assert.Equal(t, time.Nanosecond, Backoff{Base: time.Nanosecond, Max: time.Nanosecond}.Delay(1))
	assert.Equal(t, DefaultBackoff(), Backoff{Base: time.Second, Max: 5 * time.Minute})
}

func TestDLQReason(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "permanent", dlqReason("permanent", errors.New("x")))
	xe := errorx.InvalidArgument("DEVICE_INVALID", "设备非法")
	assert.Equal(t, "permanent:DEVICE_INVALID", dlqReason("permanent", Permanent(xe)))
}
