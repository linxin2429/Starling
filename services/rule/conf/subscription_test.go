package conf

import (
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestSubscription(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig().Subscription
	require.NoError(t, cfg.validate())
	require.Equal(t, int64(400000), cfg.MaxEntries)
	require.Equal(t, int64(2560), cfg.BytesPerSecond)
	tenant := idgen.NewString()
	cfg.Tenants = []string{tenant, idgen.NewString()}
	cfg.TrustedProxies = []string{"127.0.0.1/32", "::1/128"}
	cfg.WSAddr = "[::1]:8080"
	require.NoError(t, cfg.validate())
	for name, change := range map[string]func(*Subscription){
		"empty":     func(c *Subscription) { c.WSAddr = "localhost" },
		"zero":      func(c *Subscription) { c.WSAddr = ":0" },
		"invalid":   func(c *Subscription) { c.WSAddr = ":65536" },
		"proxy":     func(c *Subscription) { c.TrustedProxies = []string{"bad"} },
		"epoch":     func(c *Subscription) { c.StreamEpoch = "bad.name" },
		"entries":   func(c *Subscription) { c.MaxEntries = 1 },
		"excess":    func(c *Subscription) { c.MaxEntries = 40_000_001 },
		"bytes":     func(c *Subscription) { c.BytesPerSecond = 0 },
		"rate":      func(c *Subscription) { c.BytesPerSecond = 320*1024 + 1 },
		"duplicate": func(c *Subscription) { c.Tenants = []string{tenant, tenant} },
		"tenant":    func(c *Subscription) { c.Tenants = []string{"invalid"} },
		"uuid":      func(c *Subscription) { c.Tenants = []string{uuid.NewV4().String()} },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := cfg
			change(&candidate)
			require.Error(t, candidate.validate())
		})
	}
}
