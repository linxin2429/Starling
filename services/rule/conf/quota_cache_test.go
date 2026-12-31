package conf

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestQuotaCacheConfig(t *testing.T) {
	cfg := freshConfig(t, "eval")
	require.Equal(t, QuotaCacheConfig{TTL: 5 * time.Minute, Capacity: 20_000}, cfg.QuotaCache)
	path := filepath.Join(t.TempDir(), "quota.yaml")
	require.NoError(t, os.WriteFile(path, []byte("quota_cache:\n  ttl: 1m\n  capacity: 1000\n"), 0o600))
	require.NoError(t, load(&cfg, path, useEnv()))
	require.Equal(t, QuotaCacheConfig{TTL: time.Minute, Capacity: 1000}, cfg.QuotaCache)
	require.NoError(t, load(&cfg, path, useEnv("IOT_RULE_QUOTA_CACHE__TTL=10m", "IOT_RULE_QUOTA_CACHE__CAPACITY=200000")))
	require.Equal(t, QuotaCacheConfig{TTL: 10 * time.Minute, Capacity: 200_000}, cfg.QuotaCache)
	for _, bad := range []QuotaCacheConfig{
		{TTL: 0, Capacity: 1000},
		{TTL: 59 * time.Second, Capacity: 1000},
		{TTL: 10*time.Minute + 1, Capacity: 1000},
		{TTL: time.Minute, Capacity: 0},
		{TTL: time.Minute, Capacity: 999},
		{TTL: time.Minute, Capacity: 200_001},
	} {
		cfg.QuotaCache = bad
		require.ErrorContains(t, cfg.Validate(), "quota_cache.")
	}
	sink := freshConfig(t, "sink")
	sink.QuotaCache = QuotaCacheConfig{}
	require.NoError(t, sink.Validate())
}
