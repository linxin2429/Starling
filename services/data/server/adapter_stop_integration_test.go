//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// stoppedAdapter 使用独立的写入接入端，关闭它时保留数据库节点与独立验证连接。
func (r *writerRig) stoppedAdapter(t *testing.T, nw *testcontainers.DockerNetwork) func() {
	t.Helper()
	ctx := t.Context()
	const script = `trap 'exit 0' TERM
echo 'firstEp tdengine:6030' > /etc/taos/taos.cfg
taosadapter &
tail -f /dev/null &
wait`
	v, err := testcontainers.Run(ctx, testutil.TDengineImage,
		network.WithNetwork([]string{"standalone-writer"}, nw),
		testcontainers.WithExposedPorts(testutil.TaosAdapterPort),
		testcontainers.WithEntrypoint("sh", "-ec", script),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/metrics").WithPort(testutil.TaosAdapterPort)))
	if v != nil {
		t.Cleanup(func() { assert.NoError(t, testcontainers.TerminateContainer(v)) })
	}
	require.NoError(t, err)
	addr, err := v.PortEndpoint(ctx, testutil.TaosAdapterPort, "")
	require.NoError(t, err)
	exec := func(script string) {
		code, _, err := v.Exec(ctx, []string{"sh", "-ec", script})
		require.NoError(t, err)
		require.Zero(t, code)
	}
	exec("kill -TERM $(pidof taosadapter)")
	require.Eventually(t, func() bool {
		code, _, err := v.Exec(ctx, []string{"pidof", "taosadapter"})
		return err == nil && code == 1
	}, 15*time.Second, 100*time.Millisecond)
	saved := r.cfg.TDengine.Endpoints
	t.Cleanup(func() { r.cfg.TDengine.Endpoints = saved })
	r.cfg.TDengine.Endpoints = []string{addr}
	return func() { exec("taosadapter </dev/null >/dev/null 2>&1 &") }
}
