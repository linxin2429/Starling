//go:build integration

package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/ota/conf"
)

func TestService(t *testing.T) {
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	database := pg.NewDatabase(t)
	t.Setenv("IOT_OTA_MIGRATE__DSN", database.MigratorDSN)
	t.Setenv("IOT_OTA_MIGRATE__PASSWORD", database.Password)
	t.Setenv("IOT_OTA_MIGRATE__APP_ROLE", database.AppRole())
	t.Setenv("IOT_OTA_MIGRATE__PLATFORM_ROLE", database.PlatformRole())
	for range 2 {
		require.NoError(t, Migrate(ctx, "", []string{"up"}))
	}

	url := mqtest.StartNATS(t)
	conn, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	t.Setenv("IOT_OTA_DB__DSN", database.AppDSN)
	t.Setenv("IOT_OTA_DB__PASSWORD", database.Password)
	t.Setenv("IOT_OTA_DB_PLATFORM__DSN", database.PlatformDSN)
	t.Setenv("IOT_OTA_DB_PLATFORM__PASSWORD", database.Password)
	t.Setenv("IOT_OTA_NATS__SERVERS", url)
	t.Setenv("IOT_OTA_NATS__PASSWORD", database.Password)
	t.Setenv("IOT_OTA_GRPC__ADDR", "127.0.0.1:0")
	t.Setenv("IOT_OTA_APP__ADMIN__ADDR", "127.0.0.1:0")
	t.Setenv("IOT_OTA_APP__SHUTDOWN__DRAIN_DELAY", "0s")
	for _, name := range []string{"SIGNING", "SERVICE_TOKEN"} {
		sk, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		key, err := sk.MarshalPEM()
		require.NoError(t, err)
		t.Setenv(conf.EnvPrefix+name+"__ACTIVE", "test")
		t.Setenv(conf.EnvPrefix+name+"__KEYS__TEST__PRIVATE_KEY", string(key))
	}
	require.ErrorContains(t, Serve(ctx, ""), "AUDIT")
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.AuditStream(mq.StreamOptions{})))
	cfg, err := conf.LoadConfig("")
	require.NoError(t, err)
	kv, err := leader.EnsureBucket(ctx, js, cfg.Leader)
	require.NoError(t, err)
	stream, err := js.Stream(ctx, mq.StreamAudit)
	require.NoError(t, err)
	stop := startReplica(t, &cfg)
	owner := waitForOwner(t, kv, "")
	require.Eventually(t, func() bool {
		_, err := stream.GetLastMsgForSubject(ctx, "audit.ota.platform_task.started")
		return err == nil
	}, 20*time.Second, 100*time.Millisecond)
	startReplica(t, &cfg)
	stop()
	waitForOwner(t, kv, owner)
	// 第一任主节点退出时只持久化结束记录，由继任者发送。
	require.Eventually(t, func() bool {
		_, err := stream.GetLastMsgForSubject(ctx, "audit.ota.platform_task.finished")
		return err == nil
	}, 20*time.Second, 100*time.Millisecond)
}

func waitForOwner(t *testing.T, kv jetstream.KeyValue, old string) string {
	t.Helper()
	var id string
	require.Eventually(t, func() bool {
		v, err := kv.Get(t.Context(), election)
		if err != nil {
			return false
		}
		id = string(v.Value())
		return id != "" && id != old
	}, 30*time.Second, 100*time.Millisecond)
	return id
}

func startReplica(t *testing.T, cfg *conf.Config) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	a, err := app.New(ctx, cfg.App, app.WithoutDefaultLogger())
	require.NoError(t, err)
	addr, err := register(ctx, a, cfg)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Fatal("OTA 未能按时退出")
		}
	})
	t.Cleanup(stop)
	conn, err := grpc.NewClient(addr.String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := health.NewHealthClient(conn)
	require.Eventually(t, func() bool {
		probe, end := context.WithTimeout(ctx, 3*time.Second)
		defer end()
		r, err := client.Check(probe, &health.HealthCheckRequest{})
		return err == nil && r.GetStatus() == health.HealthCheckResponse_SERVING
	}, 20*time.Second, 100*time.Millisecond)
	return stop
}
