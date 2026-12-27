package push

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOrderedReplacement(t *testing.T) {
	var events []string
	action := func(_ context.Context, op string, slot int) error {
		events = append(events, fmt.Sprintf("%s-%d", op, slot))
		return nil
	}
	require.NoError(t, Rolling(t.Context(), action))
	require.Equal(t, []string{"start-2", "stop-0", "start-0", "stop-1"}, events)
	for slot, mode := range []string{"kill", "pause"} {
		events = nil
		err := Interrupt(t.Context(), action, mode, slot, func(context.Context) error { return errors.New("观测失败") })
		require.ErrorContains(t, err, "观测失败")
		if mode == "pause" {
			require.Equal(t, []string{"pause-1", "resume-1"}, events)
		} else {
			require.Equal(t, []string{"kill-0", "start-0"}, events)
		}
	}
	require.Error(t, Interrupt(t.Context(), action, "other", 0, nil))
	fail := func(context.Context, string, int) error { return errors.New("不可用") }
	require.Error(t, Rolling(t.Context(), fail))
	require.Error(t, Interrupt(t.Context(), fail, "kill", 0, nil))
}

func TestDisableRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var calls []bool
	toggle := func(ctx context.Context, disabled bool) error {
		calls = append(calls, disabled)
		return ctx.Err()
	}
	err := Disable(ctx, toggle, func(ctx context.Context) error { cancel(); return ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []bool{true, false}, calls)
	require.Error(t, Disable(ctx, toggle, nil))
}

type capture func(*http.Request) (*http.Response, error)

func (f capture) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBlackhole(t *testing.T) {
	var operations []string
	p := Proxy{Ports: Ports{HTTP: 24479, Control: 24485, Proxy: 24486}, Client: &http.Client{Transport: capture(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, r.Body.Close())
		require.Equal(t, "127.0.0.1:24485", r.URL.Host)
		operations = append(operations, string(body))
		return &http.Response{StatusCode: 201, Body: http.NoBody}, nil
	})}}
	require.NoError(t, p.Route(t.Context()))
	require.NoError(t, p.Blackhole(t.Context()))
	require.Len(t, operations, 3)
	require.Contains(t, operations[0], "127.0.0.1:24479")
	require.Contains(t, operations[0], "127.0.0.1:24486")
	require.Contains(t, operations[1], "upstream")
	require.Contains(t, operations[2], "downstream")
	require.True(t, strings.Contains(operations[2], `"timeout":0`))
	p.Client.Transport = capture(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
	})
	require.Error(t, p.Blackhole(t.Context()))
}
