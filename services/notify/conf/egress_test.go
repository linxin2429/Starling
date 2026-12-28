package conf

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func TestEgressConfig(t *testing.T) {
	t.Parallel()
	c := DefaultEgressConfig()
	require.NoError(t, c.Validate())
	require.Empty(t, c.EnabledChannels)
	cfg := c.ClientConfig()
	require.Zero(t, cfg.MaxRedirects)
	require.Empty(t, cfg.ProxyURL)
	require.EqualValues(t, 16384, cfg.MaxResponseHeaderBytes)

	for _, kind := range dispatch.Channels() {
		host, port := kind.Address(dispatch.Endpoint{})
		if host == "" {
			host = "approved.example.org"
		}
		c := DefaultEgressConfig()
		c.EnabledChannels = []string{string(kind)}
		c.Targets = []egress.Target{{Host: host, Port: port, CIDRs: []string{"64.1.2.3"}}}
		require.NoError(t, c.Validate())
		c.EnabledChannels = append(c.EnabledChannels, string(kind))
		require.Error(t, c.Validate())
	}
	for _, mutate := range []func(*EgressConfig){
		func(c *EgressConfig) { c.ProxyURL = "https://unapproved.invalid" },
		func(c *EgressConfig) { c.PolicyRevision = 0 },
		func(c *EgressConfig) { c.MaxRedirects = 1 },
		func(c *EgressConfig) { c.Timeout = 9 * time.Second },
		func(c *EgressConfig) { c.DialTimeout = 0 },
		func(c *EgressConfig) { c.MaxResponseBytes = 65537 },
		func(c *EgressConfig) { c.SendSlots = 7 },
		func(c *EgressConfig) { c.ProbeSlots = 3 },
		func(c *EgressConfig) { c.QuerySlots = 9 },
		func(c *EgressConfig) { c.Targets = nil },
		func(c *EgressConfig) { c.Targets[0].CIDRs = []string{"bad"} },
		func(c *EgressConfig) { c.EnabledChannels = []string{"INBOX"} },
		func(c *EgressConfig) { c.EnabledChannels = []string{"SMTP"} },
		func(c *EgressConfig) { c.EnabledChannels = []string{"ALI_SMS"} },
	} {
		c := DefaultEgressConfig()
		c.EnabledChannels = []string{"WEBHOOK"}
		c.Targets = []egress.Target{{Host: "approved.example.org", Port: 443, CIDRs: []string{"64.1.2.3"}}}
		mutate(&c)
		require.Error(t, c.Validate())
	}
}

func TestDeliveryConfig(t *testing.T) {
	t.Parallel()
	d := DefaultDeliveryConfig()
	require.NoError(t, d.Validate())
	require.Equal(t, dispatch.RetryLimits{AutoLimit: 4, ManualLimit: 2}, d.Limits())
	require.NoError(t, DeliveryConfig{AutoAttempts: 1}.Validate())
	for _, cfg := range []DeliveryConfig{{}, {AutoAttempts: 5}, {AutoAttempts: 2, ManualAttempts: 3}, {AutoAttempts: 2, ManualAttempts: -1}} {
		require.Error(t, cfg.Validate())
	}
}
