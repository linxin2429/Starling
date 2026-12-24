package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestConnectorFaultScope(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	t.Setenv("IOT_TEST_SUITE", "load")
	t.Setenv("IOT_LOAD_PROJECT", "starling-load-test")
	t.Setenv("IOT_DAILY_PROJECT", "starling-load-test")
	t.Setenv("IOT_LOAD_GATEWAY", "127.0.0.1")
	t.Setenv("IOT_LOAD_ROOT", root)
	work := filepath.Join(root, "tmp", "load")
	require.NoError(t, os.MkdirAll(work, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(work, "project"), []byte("starling-load-test"), 0o600))
	never := func(context.Context) error { t.Fatal("越过压测隔离"); return nil }
	require.Error(t, WithConnectorFault(ctx, smallBaseline, "kill", []string{"nats"}, never))
	t.Setenv("IOT_DAILY_PROJECT", "starling")
	require.Error(t, WithConnectorFault(ctx, smoke, "kill", []string{"nats"}, never))
	require.Error(t, WithConnectorFault(ctx, smallBaseline, "start", []string{"nats"}, never))
	require.Error(t, WithConnectorFault(ctx, smallBaseline, "stop", []string{"other"}, never))
	require.Error(t, WithConnectorFault(ctx, smallBaseline, "pause", nil, never))
}

func TestConnectorFaultGroup(t *testing.T) {
	for _, action := range []string{"pause", "stop", "kill"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			t.Setenv("IOT_DAILY_PROJECT", "starling")
			l := &layout{scenario: scenario{Name: smallBaseline}, project: "starling-load-test"}
			c := containers{l: l, clk: clock.Real()}
			services := []string{"nats", "nats-2", "nats-3"}
			ids := []string{strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)}
			failure := errors.New("业务断言失败")
			queried, raised, ready := 0, 0, 0
			c.run = func(ctx context.Context, args ...string) ([]byte, error) {
				require.NoError(t, ctx.Err())
				switch args[0] {
				case "ps":
					require.Contains(t, args, "label=com.docker.compose.project=starling-load-test")
					require.Contains(t, args, "label=com.docker.compose.service="+services[queried])
					queried++
					return []byte(ids[queried-1]), nil
				case "pause", "stop", "kill":
					require.Equal(t, action, args[0])
					require.Equal(t, ids, args[len(args)-3:])
				case "unpause", "start":
					if action == "pause" {
						require.Equal(t, "unpause", args[0])
					} else {
						require.Equal(t, "start", args[0])
					}
					require.Equal(t, ids[raised], args[1])
					raised++
				case "inspect":
					if raised == 3 {
						ready++
						return []byte("{\"Running\":true}"), nil
					}
					return fmt.Appendf(nil, "{\"Running\":%t,\"Paused\":%t}", action == "pause", action == "pause"), nil
				default:
					t.Fatalf("未登记的故障命令 %v", args)
				}
				return nil, nil
			}
			err := c.connectorFault(ctx, action, services, func(context.Context) error {
				cancel()
				return failure
			})
			require.ErrorIs(t, err, failure)
			require.Equal(t, 3, ready)
		})
	}
}

func TestConnectorFaultPartial(t *testing.T) {
	t.Setenv("IOT_DAILY_PROJECT", "starling")
	c := containers{l: &layout{project: "starling-load-test", scenario: scenario{Name: smallBaseline}}, clk: clock.Real()}
	target := strings.Repeat("f", 64)
	stopped, restored := false, false
	c.run = func(_ context.Context, args ...string) ([]byte, error) {
		switch args[0] {
		case "ps":
			return []byte(target), nil
		case "kill":
			stopped = true
			return nil, errors.New("Docker 请求超时")
		case "inspect":
			return fmt.Appendf(nil, "{\"Running\":%t}", restored), nil
		case "start":
			restored = stopped
			return nil, nil
		}
		return nil, errors.New("未登记动作")
	}
	never := func(context.Context) error { t.Fatal("未成功注入"); return nil }
	require.Error(t, c.connectorFault(t.Context(), "kill", []string{"valkey", "valkey"}, never))
	require.False(t, stopped)
	require.Error(t, c.connectorFault(t.Context(), "kill", []string{"valkey"}, never))
	require.True(t, restored)
}

func TestDeviceMetricTargets(t *testing.T) {
	t.Setenv("IOT_DAILY_PROJECT", "starling")
	c := containers{l: &layout{project: "starling-load-test", scenario: scenario{Name: smallBaseline}}, clk: clock.Real()}
	n := 1
	c.run = func(_ context.Context, args ...string) ([]byte, error) {
		switch args[0] {
		case "ps":
			return []byte(strings.Repeat("e", 64)), nil
		case "inspect":
			n++
			return fmt.Appendf(nil, `{"starling-load-test_default":{"IPAddress":"172.30.1.%d","Gateway":"172.30.1.1"}}`, n), nil
		}
		return nil, errors.New("非读操作")
	}
	addrs, err := c.deviceMetricTargets(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"172.30.1.2:9090", "172.30.1.3:9090"}, addrs)
	t.Setenv("IOT_TEST_SUITE", "daily")
	_, err = DeviceMetricTargets(t.Context(), smallBaseline)
	require.Error(t, err)
}
