package server

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/push/conf"
)

func TestAssemblyFailures(t *testing.T) {
	require.Error(t, Serve(t.Context(), ""))
	bad := conf.DefaultConfig()
	_, err := New(t.Context(), &bad, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.Error(t, err)
	_, err = listen(t.Context(), "invalid", 1024)
	require.Error(t, err)
}

func TestBroadcastFailureStopsStartup(t *testing.T) {
	boom := errors.New("订阅失败")
	err := run(t.Context(), nil, make(chan struct{}), app.ComponentFunc("broadcast", func(context.Context) error { return boom }))
	require.ErrorIs(t, err, boom)
}
