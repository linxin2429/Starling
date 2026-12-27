package server

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/services/command/conf"
)

func TestSubscriptionCheck(t *testing.T) {
	var brokerErr error
	nats := health.Func("nats", func(context.Context) error { return brokerErr })
	started := make(chan struct{})
	check := subscriptionCheck(nats, started)
	require.Equal(t, nats.Name(), check.Name())
	require.Error(t, check.Check(t.Context()))
	close(started)
	require.NoError(t, check.Check(t.Context()))
	brokerErr = errors.New("JetStream disconnected")
	require.ErrorIs(t, check.Check(t.Context()), brokerErr)
}

func TestInvalidStartup(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	require.Error(t, Serve(t.Context(), missing))
	require.Error(t, Migrate(t.Context(), missing, []string{"status"}))
	cfg := conf.DefaultConfig()
	cfg.Migrate.PlatformRole = "invalid-role"
	require.Error(t, RunMigrate(t.Context(), &cfg, []string{"status"}, io.Discard))
}
