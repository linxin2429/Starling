//go:build integration

package server

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/latest"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// stoppedValkey 在专属容器内真正关闭并重新启动 Valkey 进程，保留容器的随机端口映射。
func (r *writerRig) stoppedValkey(t *testing.T, duration time.Duration) {
	t.Helper()
	ctx := t.Context()
	const daemon = `valkey-server --daemonize yes --requirepass "$TEST_PASS"`
	cfg := r.cfg.Cache
	cfg.Password = rand.Text()
	cfg.MaxRetries = -1
	cfg.DialTimeout = time.Second
	v, err := testcontainers.Run(ctx, pkgtest.ValkeyImage,
		testcontainers.WithEnv(map[string]string{"TEST_PASS": cfg.Password}),
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithEntrypoint("sh", "-ec", "trap 'exit 0' TERM; "+daemon+" && tail -f /dev/null & wait"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp")))
	if v != nil {
		t.Cleanup(func() { assert.NoError(t, testcontainers.TerminateContainer(v)) })
	}
	require.NoError(t, err)
	addr, err := v.PortEndpoint(ctx, "6379/tcp", "")
	require.NoError(t, err)
	cfg.Addrs = []string{addr}
	client, err := cache.Open(cfg, cache.WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	original, reader := r.cfg.Cache, r.live
	defer func() { r.cfg.Cache, r.live = original, reader }()
	r.cfg.Cache, r.live = cfg, latest.NewReader(client)

	u := r.run(t, "valkey-stopped", conf.UnitWriter)
	defer u.stop()
	r.ready(t)
	r.ensureModel(t, 1)
	require.NoError(t, client.Ping(ctx).Err())
	require.NoError(t, client.ShutdownNoSave(ctx).Err())
	require.Error(t, client.Ping(ctx).Err())
	ack := r.send(t, r.property(time.Now(), rpm(45)))
	u.waitGauge(t, valkeyGauge, 1)
	r.acked(t, ack, service.WriterTD)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
	r.noRedelivery(t, service.WriterLatest, duration)
	code, _, err := v.Exec(ctx, []string{"sh", "-ec", daemon})
	require.NoError(t, err)
	require.Zero(t, code)
	u.waitGauge(t, valkeyGauge, 0)
	r.acked(t, ack, service.WriterLatest)
	r.latest(t, 45, true)
}
