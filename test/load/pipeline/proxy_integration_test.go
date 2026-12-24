//go:build integration

package pipeline

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/load/scriptproxy"
)

// 用实际 gRPC 健康服务及代理断开 TCP 连接，容器动作由受控模型记录。
func proxyCaller(t *testing.T, e *experiment) scriptv1.InternalServiceClient {
	t.Helper()
	listen := func() net.Listener {
		l, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		return l
	}
	upstream := listen()
	service := grpc.NewServer()
	healthv1.RegisterHealthServer(service, health.NewServer())
	var wg sync.WaitGroup
	wg.Go(func() { assert.NoError(t, service.Serve(upstream)) })
	t.Cleanup(func() { service.Stop(); wg.Wait() })

	ctx := t.Context()
	scripts, err := e.pool(ctx)
	require.NoError(t, err)
	callers, err := e.containers.replicas(ctx, "processor", 2)
	require.NoError(t, err)
	e.proxy = &crashProxy{c: e.containers, scripts: scripts, callers: callers}
	listener := listen()
	proxy, err := scriptproxy.Start(listener, upstream.Addr().String(), func(ctx context.Context) error {
		return e.proxy.terminate(ctx, scripts[0])
	})
	require.NoError(t, err)
	e.proxy.instances = []*scriptproxy.Proxy{proxy}
	t.Cleanup(func() { require.NoError(t, e.proxy.close(context.WithoutCancel(ctx))) })
	cc, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	return scriptv1.NewInternalServiceClient(cc)
}

func TestCrashRecovery(t *testing.T) {
	for _, recovered := range []bool{true, false} {
		t.Run("victim_recovered_"+strconv.FormatBool(recovered), func(t *testing.T) {
			e, m := timedFault(t, scriptAlloc)
			x := Product{Tenant: "a", TenantID: idgen.NewString(), ID: idgen.NewString(), Version: 2}
			v := Product{Tenant: "e", TenantID: idgen.NewString(), ID: idgen.NewString(), Version: 1}
			e.cat.Products = []Product{x, v}
			e.t.Phases[0].Name = "crash"
			client := proxyCaller(t, e)
			var value atomic.Int64
			e.monitor = promMonitor(t, func(_, _ string) string { return strconv.FormatInt(value.Add(1), 10) })

			var hit bool
			e.containers.run = func(ctx context.Context, args ...string) ([]byte, error) {
				if args[0] != "logs" {
					return m.engine(ctx, args...)
				}
				if !hit {
					hit = true
					invoke, cancel := context.WithTimeout(ctx, 3*time.Second)
					defer cancel()
					_, err := client.DecodeRaw(invoke, &scriptv1.DecodeRawRequest{Script: &scriptv1.ScriptRef{TenantId: x.TenantID, ProductId: x.ID, Version: x.Version}})
					require.Error(t, err)
					require.NoError(t, invoke.Err())
					require.Len(t, e.proxy.instances[0].Events(), 2)
					e.proxy.wg.Wait()
				}
				now := e.clk.Now()
				logLine := func(p Product, at time.Time, msg string) string {
					raw, err := json.Marshal(circuit{Time: at, Msg: msg, Tenant: p.TenantID, Product: p.ID, Version: p.Version})
					require.NoError(t, err)
					return string(raw) + "\n"
				}
				lines := logLine(x, now, "脚本版本熔断打开") + logLine(v, now, "脚本版本熔断打开")
				if recovered {
					lines += logLine(v, now.Add(5*time.Minute), "脚本版本隔离解除")
				}
				return []byte(lines), nil
			}
			err := e.inject(t.Context())
			if recovered {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errFailed)
			}
			require.Equal(t, 1.0, e.r.Metrics["proxy.kills"])
			require.Equal(t, 1.0, e.r.Metrics["proxy.interrupted.127.0.0.1"])
			cmds := strings.Join(m.commands, "\n")
			require.Contains(t, cmds, "kill --signal=KILL "+e.proxy.scripts[0].id)
			require.Contains(t, cmds, "start "+e.proxy.scripts[0].id)
			require.True(t, m.states[e.proxy.scripts[0].id].Running)
		})
	}
}
