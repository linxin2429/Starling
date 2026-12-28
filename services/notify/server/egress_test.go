package server

import (
	"context"
	"testing"

	"github.com/linxin2429/Starling/pkg/rollout"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/services/notify/conf"
)

func isolatedConfig(t *testing.T) conf.Config {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.Units = "egress"
	cfg.App.Name = cfg.Identity()
	cfg.App.Env = app.EnvTest
	cfg.App.Admin.Addr = ""
	cfg.App.Shutdown.DrainDelay = 0
	cfg.Notify.Target = "passthrough:///127.0.0.1:1"
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	private, err := k.MarshalPEM()
	require.NoError(t, err)
	cfg.ServiceToken.Active = "isolated"
	cfg.ServiceToken.Keys = map[string]conf.ServiceKey{"isolated": {PrivateKey: string(private)}}
	return cfg
}

func TestIsolatedUnit(t *testing.T) {
	cfg := isolatedConfig(t)
	require.NoError(t, cfg.Validate())
	require.Error(t, runEgress(t.Context(), nil))
	bad := cfg
	bad.DB.DSN = "postgres://forbidden"
	require.Error(t, runEgress(t.Context(), &bad))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, runEgress(ctx, &cfg))
}

func TestIsolatedRegistration(t *testing.T) {
	cfg := isolatedConfig(t)
	a, err := app.New(t.Context(), cfg.App)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	for _, mutate := range []func(*conf.Config){
		func(c *conf.Config) { c.Egress.MaxRedirects = 1 },
		func(c *conf.Config) { c.ServiceToken.Active = "missing" },
		func(c *conf.Config) { c.Notify.Target = "" },
	} {
		bad := cfg
		mutate(&bad)
		require.Error(t, registerEgress(a, &bad))
	}
	require.NoError(t, registerEgress(a, &cfg))
	require.Error(t, registerEgress(a, &cfg))
	_, err = newDelivery(nil, nil, nil, nil, nil, nil, nil, nil, conf.DefaultDeliveryConfig(), rollout.Gate{}, "test")
	require.Error(t, err)
}
