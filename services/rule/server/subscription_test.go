package server

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/conf"
)

func TestSubscriptionQuotas(t *testing.T) {
	t.Parallel()
	cfg := conf.DefaultConfig()
	cfg.Subscription.Tenants = nil
	require.Empty(t, subQuotas(cfg.Subscription))
	cfg.Subscription.TrustedProxies = []string{"invalid"}
	require.Error(t, wireSubscription(t.Context(), &wiring{cfg: &cfg}))
	for range 7 {
		cfg.Subscription.Tenants = append(cfg.Subscription.Tenants, idgen.NewString())
	}
	tenants := cfg.Subscription.Tenants
	before := slices.Clone(tenants)
	quotas := subQuotas(cfg.Subscription)
	require.Len(t, quotas, len(tenants))
	var entries, rate int64
	for _, q := range quotas {
		entries += q.Entries
		rate += q.BytesPerSecond
		require.Positive(t, q.BytesPerSecond)
		require.Positive(t, q.Entries)
	}
	require.Equal(t, cfg.Subscription.BytesPerSecond, rate)
	require.Equal(t, cfg.Subscription.MaxEntries, entries)
	require.Equal(t, before, tenants)
	slices.Reverse(tenants)
	require.Equal(t, quotas, subQuotas(cfg.Subscription))
}
