package nodecontrol

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestDomainLifecycle(t *testing.T) {
	t.Parallel()
	exerciseDomain(t, mqtest.RunServer(t))
}

// exerciseDomain 在真正的 JetStream 上验证初始缺口、重复投递和死信处置。
// 生命周期与 core 订阅独立，停止 DOMAIN 后仍须能处理踢线。
func exerciseDomain(t *testing.T, url string) {
	t.Helper()
	ctx := t.Context()
	conn := dial(t, url)
	opts := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(), mq.DomainStream(opts), mq.DLQStream(opts)))
	observer := dial(t, url)
	sender := controller(t, "caller", observer)
	c := controller(t, "node", conn)
	r := newRecord()
	require.NoError(t, c.Subscribe(ctx, r))
	d, err := c.NewDomain(r, r)
	require.NoError(t, err)
	pub := mq.NewPublisher(observer, mq.PublisherOptions{Service: "device"})
	send := func(event mq.Event) {
		t.Helper()
		_, err := pub.Publish(ctx, event)
		require.NoError(t, err)
	}
	// 早于快照的事件由 OnGap 处理。有效的 Accept 必须在建好 durable 后才能开始。
	send(sample(t, deviceRevoked))
	send(sample(t, certificateRevoked))
	send(sample(t, tenantDisabled))
	run, stop := context.WithCancel(ctx)
	defer stop()
	stopped := make(chan error, 1)
	go func() { stopped <- d.Run(run) }()
	receive(t, d.Ready())
	require.Error(t, d.Run(run))
	require.Equal(t, int32(1), r.resets.Load())
	require.Equal(t, int32(1), r.gaps.Load())

	// 首次设备吊销的处理暂时失败。重投仍要调用业务回调。
	revoked := sample(t, deviceRevoked)
	r.reject.Store(true)
	send(revoked)
	deleted := receive(t, r.devices)
	require.Equal(t, revoked.Tenant, deleted.device.TenantID)
	r.reject.Store(false)
	require.Equal(t, deleted, receive(t, r.devices))
	certificate := sample(t, certificateRevoked)
	send(certificate)
	require.Equal(t, certificate.Tenant, receive(t, r.certs).tenant)
	for _, kind := range []string{tenantDisabled, tenantEnabled} {
		ev := sample(t, kind)
		send(ev)
		require.Equal(t, biz.Tenant{ID: ev.Tenant, Version: 3, Enabled: kind == tenantEnabled}, receive(t, r.tenants))
	}

	// 新版本事件不进 DLQ。已识别的非法消息进入各自的 DLQ 并触发登记的补偿。
	unknown := sample(t, deviceRevoked)
	unknown.Type = "iot.device.device.access_revoked.v2"
	send(unknown)
	for _, kind := range []string{deviceRevoked, certificateRevoked, tenantEnabled} {
		ev := sample(t, kind)
		ev.Payload.(*eventv1.DomainEvent).AggregateVersion = 0
		send(ev)
	}
	require.Equal(t, mq.DLQReasonPermanent, receive(t, r.dead))
	require.Eventually(t, func() bool {
		stats, err := observer.DLQStats(ctx, "dlq.connector.>")
		return err == nil && len(stats.Subjects) == 3 && stats.LastSeq == 3 && r.resets.Load() == 2
	}, 5*time.Second, 10*time.Millisecond)
	stop()
	require.NoError(t, receive(t, stopped))
	require.Empty(t, r.devices)
	require.Empty(t, r.tenants)
	require.Empty(t, r.certs)
	req := controls()[0]
	require.Equal(t, biz.Done, sender.Send(ctx, c.node, req))
	require.Equal(t, req, receive(t, r.controls))
	require.NoError(t, c.Drain(ctx))
	require.Equal(t, biz.NoResponder, sender.Send(ctx, c.node, req))
}

func TestStopDuringEnsure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	conn := dial(t, mqtest.RunServer(t))
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(), mq.DomainStream(mq.StreamOptions{})))
	c := controller(t, "node", conn)
	r := newRecord()
	r.reject.Store(true)
	require.NoError(t, c.Subscribe(ctx, r))
	d, err := c.NewDomain(r, r)
	require.NoError(t, err)
	run, stop := context.WithCancel(ctx)
	defer stop()
	stopped := make(chan error, 1)
	go func() { stopped <- d.Run(run) }()
	require.Eventually(t, func() bool { return r.gaps.Load() > 0 && r.resets.Load() > 0 }, 2*time.Second, time.Millisecond)
	stop()
	require.NoError(t, receive(t, stopped))
	select {
	case <-d.Ready():
		t.Error("缺口修复未完成时不应就绪")
	default:
	}
}

func TestBoundedDrain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := mqtest.RunServer(t)
	sender := controller(t, "sender", dial(t, url))
	recipient := controller(t, "node", dial(t, url))
	inside, release := make(chan struct{}), make(chan struct{})
	r := newRecord()
	r.handle = func(ctx context.Context, _ biz.Control) (biz.Outcome, int) {
		close(inside)
		select {
		case <-ctx.Done():
			return biz.Rejected, 0
		case <-release:
			return biz.Done, 1
		}
	}
	require.NoError(t, recipient.Subscribe(ctx, r))
	result := make(chan biz.Outcome, 1)
	go func() { result <- sender.Send(ctx, recipient.node, controls()[0]) }()
	receive(t, inside)
	expired, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, recipient.Drain(expired), context.Canceled)
	close(release)
	require.Equal(t, biz.Done, receive(t, result))
	receive(t, recipient.sub.Closed())
}
