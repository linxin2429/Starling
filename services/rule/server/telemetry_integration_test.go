//go:build integration

package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/rule/conf"
)

// 启用遥测日志的完整顺序：缺流时拒绝启动；登记前照常就绪；登记后认领分区并标记已处理；之后只关闭配置的副本不能就绪，
// 换成新的来源代才能停用，旧登记随即归档。
func TestTelemetryLifecycle(t *testing.T) {
	s := &stack{iam: &iamPeer{}, tenant: idgen.NewString(), user: idgen.NewString(), device: idgen.NewString(), product: idgen.NewString()}
	c := s.config(t)
	ctx := t.Context()
	epoch := idgen.New()
	c.Telemetry = conf.Telemetry{Enabled: true, SourceEpoch: epoch.String()}
	_, err := New(ctx, c, app.WithoutDefaultLogger())
	require.ErrorIs(t, err, mq.ErrStreamMismatch, "启用后缺少流时不能静默退回旧链路")

	bus, err := mq.Connect(ctx, c.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	opts := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(ctx, bus.JetStream(), mq.TelemetryStreams(1, opts, opts, opts, opts)...))
	h, err := New(ctx, c, app.WithoutDefaultLogger())
	require.NoError(t, err)
	running, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- h.Run(running) }()
	t.Cleanup(stop)
	require.Eventually(t, func() bool { return h.app.Health().Readiness(running).Up() },
		30*time.Second, 50*time.Millisecond, "登记之前不影响就绪")

	state := telemetry.NewState(bus, epoch)
	require.NoError(t, state.AddReader(ctx, telemetry.ReaderRule, 1))
	require.Eventually(t, func() bool {
		at, err := state.ReaderPosition(ctx, telemetry.ReaderRule, 0)
		return err == nil && at.Served
	}, 30*time.Second, 50*time.Millisecond, "登记后认领分区并回写已处理")
	require.Eventually(t, func() bool { return h.app.Health().Readiness(running).Up() },
		10*time.Second, 50*time.Millisecond)
	stop()
	require.NoError(t, <-done)

	c.Telemetry.Enabled = false
	h, err = New(ctx, c, app.WithoutDefaultLogger())
	require.NoError(t, err)
	closed, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	go func() { done <- h.Run(closed) }()
	require.Eventually(t, func() bool {
		report := h.app.Health().Readiness(closed)
		return !report.Up() && strings.Contains(report.Checks["rule-telemetry"].Error, "已登记")
	}, 30*time.Second, 50*time.Millisecond, "登记后只关闭配置不能就绪")
	stop()
	require.NoError(t, <-done)

	c.Telemetry.SourceEpoch = idgen.NewString()
	h, err = New(ctx, c, app.WithoutDefaultLogger())
	require.NoError(t, err)
	renewed, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	go func() { done <- h.Run(renewed) }()
	require.Eventually(t, func() bool { return h.app.Health().Readiness(renewed).Up() },
		30*time.Second, 50*time.Millisecond, "换代后可以停用")
	pool, err := db.Open(ctx, c.DB)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.Eventually(t, func() bool {
		var reason string
		err := pool.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
			return pool.Conn(ctx).Raw(`SELECT gap_reason FROM rule_source_progress WHERE stream_name='TELEMETRY_0'`).
				Scan(&reason).Error
		})
		return err == nil && reason == "SOURCE_RETIRED"
	}, 30*time.Second, 50*time.Millisecond)
	stop()
	require.NoError(t, <-done)
}
