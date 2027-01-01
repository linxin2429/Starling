package nodecontrol

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func sample(t testing.TB, ceType string) mq.Event {
	t.Helper()
	now := time.Unix(1800000000, 123456789)
	tenant, mid := idgen.New(), idgen.New()
	objectID := idgen.NewString()
	var payload proto.Message
	switch ceType {
	case deviceRevoked:
		payload = &devicev1.DeviceAccessRevokedPayload{
			DeviceId: objectID, ProductId: idgen.NewString(), ProductKey: "productK", DeviceName: "device_1",
			Revision: 3, CredentialRevision: 2, Reason: devicev1.DeviceAccessRevokedPayload_REASON_DISABLED,
		}
	case certificateRevoked:
		payload = &pkiv1.CertificateRevokedPayload{
			CertificateId: objectID, DeviceId: idgen.NewString(), FingerprintSha256: strings.Repeat("a1", 32),
			IssuerId: idgen.NewString(), RevokeTime: timestamppb.New(now),
		}
	case tenantEnabled, tenantDisabled:
		objectID = tenant.String()
		payload = &iamv1.TenantStateChangedPayload{Disabled: ceType == tenantDisabled, ChangeTime: timestamppb.New(now)}
	default:
		t.Fatalf("未知测试事件 %s", ceType)
	}
	body, err := anypb.New(payload)
	require.NoError(t, err)
	fields := strings.Split(ceType, ".")
	name := strings.Join(fields[1:4], ".")
	return mq.Event{
		ID: mid, Tenant: tenant, Time: now, Type: ceType, Source: mq.SourceOf(fields[1]), Subject: "dom." + name,
		Payload: &eventv1.DomainEvent{
			Id: mid.String(), Type: name, Source: fields[1], TenantId: tenant.String(),
			AggregateType: fields[2], AggregateId: objectID, AggregateVersion: 3, OccurTime: timestamppb.New(now), Payload: body,
		},
	}
}

func changePayload[T proto.Message](t *testing.T, event mq.Event, payload T, change func(T)) {
	t.Helper()
	envelope := event.Payload.(*eventv1.DomainEvent)
	require.NoError(t, envelope.Payload.UnmarshalTo(payload))
	change(payload)
	body, err := anypb.New(payload)
	require.NoError(t, err)
	envelope.Payload = body
}

func deliver(t *testing.T, h mq.Handler, event mq.Event) error {
	t.Helper()
	m := makeMessage(t, "", event)
	return h(t.Context(), &mq.Delivery{Message: *m})
}

func newDomainFixture() (*Domain, *record, *clock.Fake) {
	clk := clock.NewFake(time.Unix(1800000000, 0))
	logger, _ := dependencies(clk)
	r := newRecord()
	return &Domain{
		clk: clk, log: logger, reg: r, receiver: r, tenants: r, repair: make(chan struct{}, 1),
	}, r, clk
}

func TestSpecs(t *testing.T) {
	t.Parallel()
	d, r, clk := newDomainFixture()
	specs := d.specs()
	require.Len(t, specs, 3)
	for i, name := range []string{"device", "pki", "tenant"} {
		s := &specs[i]
		require.Equal(t, "connector-dom-"+name, s.Durable)
		require.Equal(t, service, s.Service)
		require.Equal(t, []string{"DOMAIN"}, s.Streams)
		require.Equal(t, jetstream.DeliverNewPolicy, s.DeliverPolicy)
		require.Equal(t, 30*time.Second, s.AckWait)
		require.Equal(t, 10*time.Second, s.HandlerTimeout)
		require.Equal(t, 100, s.MaxAckPending)
		require.Equal(t, 20, s.MaxDeliver)
		require.Equal(t, 1, s.Concurrency)
		require.Equal(t, 16, s.BatchSize)
		require.Nil(t, s.Dedup)
		next := sample(t, deviceRevoked)
		next.Type = "iot.device.device.access_revoked.v2"
		require.ErrorIs(t, deliver(t, s.Handler, next), mq.ErrSkip)
	}
	require.Equal(t, []string{"dom.device.device.access_revoked"}, specs[0].FilterSubjects)
	require.Equal(t, []string{"dom.pki.certificate.revoked"}, specs[1].FilterSubjects)
	require.ElementsMatch(t, []string{"dom.iam.tenant.enabled", "dom.iam.tenant.disabled"}, specs[2].FilterSubjects)
	ctx := t.Context()
	require.NoError(t, specs[0].OnGap(ctx))
	require.Equal(t, int32(1), r.resets.Load())
	covered, err := specs[0].CoveredUntil(ctx)
	require.NoError(t, err)
	require.Equal(t, clk.Now().Add(-10*time.Minute), covered)
	require.Nil(t, specs[1].CoveredUntil)
	require.Nil(t, specs[1].OnGap)
	require.Nil(t, specs[1].OnDeadLetter)
	require.NoError(t, specs[2].OnGap(ctx))
	require.Equal(t, int32(1), r.gaps.Load())
	covered, err = specs[2].CoveredUntil(ctx)
	require.NoError(t, err)
	require.Equal(t, time.Unix(121, 0), covered)
	specs[2].OnDeadLetter(ctx, "failed")
	require.Equal(t, "failed", receive(t, r.dead))
	r.reject.Store(true)
	require.ErrorIs(t, specs[0].OnGap(ctx), context.DeadlineExceeded)
	require.ErrorIs(t, specs[2].OnGap(ctx), context.DeadlineExceeded)
	_, err = specs[2].CoveredUntil(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestDecodeAndReplay(t *testing.T) {
	t.Parallel()
	d, r, _ := newDomainFixture()
	s := d.specs()
	for reason, want := range map[devicev1.DeviceAccessRevokedPayload_Reason]biz.Reason{
		devicev1.DeviceAccessRevokedPayload_REASON_DISABLED:         biz.Disabled,
		devicev1.DeviceAccessRevokedPayload_REASON_CREDENTIAL_RESET: biz.AccessReset,
		devicev1.DeviceAccessRevokedPayload_REASON_DELETED:          biz.Deleted,
		devicev1.DeviceAccessRevokedPayload_REASON_TOPO_REMOVED:     biz.TopoRemoved,
	} {
		event := sample(t, deviceRevoked)
		p := new(devicev1.DeviceAccessRevokedPayload)
		changePayload(t, event, p, func(p *devicev1.DeviceAccessRevokedPayload) { p.Reason = reason })
		require.NoError(t, deliver(t, s[0].Handler, event))
		seen := receive(t, r.devices)
		require.Equal(t, want, seen.reason)
		require.Equal(t, event.Tenant, seen.device.TenantID)
		require.Equal(t, p.DeviceId, seen.device.DeviceID.String())
		require.Equal(t, p.ProductId, seen.device.ProductID.String())
		require.Equal(t, p.Revision, seen.device.Revision)
		require.Equal(t, p.CredentialRevision, seen.device.CredentialRevision)
		require.Equal(t, clientID, seen.device.ClientID())
		event.Header = nats.Header{mq.HeaderReplay: {"2"}}
		event.MsgID = event.ID.String() + "-r2"
		require.NoError(t, deliver(t, s[0].Handler, event))
		require.Equal(t, seen, receive(t, r.devices))
	}
	ev := sample(t, certificateRevoked)
	var p pkiv1.CertificateRevokedPayload
	require.NoError(t, ev.Payload.(*eventv1.DomainEvent).Payload.UnmarshalTo(&p))
	require.NoError(t, deliver(t, s[1].Handler, ev))
	require.Equal(t, binding{ev.Tenant, uuid.MustParse(p.DeviceId), p.FingerprintSha256, p.IssuerId}, receive(t, r.certs))
	for _, ceType := range []string{tenantDisabled, tenantEnabled} {
		ev := sample(t, ceType)
		require.NoError(t, deliver(t, s[2].Handler, ev))
		require.Equal(t, biz.Tenant{ID: ev.Tenant, Enabled: ceType == tenantEnabled, Version: 3}, receive(t, r.tenants))
	}
	r.reject.Store(true)
	for i, ceType := range []string{deviceRevoked, certificateRevoked, tenantEnabled} {
		err := deliver(t, s[i].Handler, sample(t, ceType))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.False(t, mq.IsPermanent(err))
	}
}

func TestMalformedDomain(t *testing.T) {
	t.Parallel()
	d, r, _ := newDomainFixture()
	s := d.specs()
	for _, tc := range []struct {
		name   string
		change func(*eventv1.DomainEvent)
	}{
		{"id", func(e *eventv1.DomainEvent) { e.Id = idgen.NewString() }},
		{"tenant", func(e *eventv1.DomainEvent) { e.TenantId = idgen.NewString() }},
		{"source", func(e *eventv1.DomainEvent) { e.Source = "other" }},
		{"type", func(e *eventv1.DomainEvent) { e.Type = "wrong.type" }},
		{"aggregate", func(e *eventv1.DomainEvent) { e.AggregateType = "bad" }},
		{"aggregate_id", func(e *eventv1.DomainEvent) { e.AggregateId = "invalid" }},
		{"version", func(e *eventv1.DomainEvent) { e.AggregateVersion = 0 }},
		{"time", func(e *eventv1.DomainEvent) { e.OccurTime = nil }},
		{"payload", func(e *eventv1.DomainEvent) { e.Payload = nil }},
		{"type_url", func(e *eventv1.DomainEvent) { e.Payload.TypeUrl = "type.googleapis.com/bad.Type" }},
	} {
		for i, ceType := range []string{deviceRevoked, certificateRevoked, tenantDisabled} {
			ev := sample(t, ceType)
			tc.change(ev.Payload.(*eventv1.DomainEvent))
			require.True(t, mq.IsPermanent(deliver(t, s[i].Handler, ev)), "%s %s", ceType, tc.name)
		}
	}
	for _, test := range []func(*mq.Event){
		func(ev *mq.Event) { ev.Subject = "dom.device.device.changed" },
		func(ev *mq.Event) { ev.Source = "/iot/other" },
		func(ev *mq.Event) { ev.Tenant = uuid.Nil },
		func(ev *mq.Event) { ev.MsgID = "invalid" },
		func(ev *mq.Event) { ev.Time = ev.Time.Add(time.Second) },
		func(ev *mq.Event) { ev.Header = nats.Header{mq.HeaderReplay: {"1", "2"}} },
		func(ev *mq.Event) { ev.Header = nats.Header{mq.HeaderReplay: {"-1"}} },
		func(ev *mq.Event) { ev.Header = nats.Header{mq.HeaderReplay: {"abc"}} },
		func(ev *mq.Event) { ev.Header = nats.Header{mq.HeaderReplay: {"2"}} },
	} {
		ev := sample(t, deviceRevoked)
		test(&ev)
		require.True(t, mq.IsPermanent(deliver(t, s[0].Handler, ev)))
	}
	require.Empty(t, r.devices)
	require.Empty(t, r.certs)
	require.Empty(t, r.tenants)
}

func TestMalformedPayload(t *testing.T) {
	t.Parallel()
	d, r, _ := newDomainFixture()
	s := d.specs()
	for _, change := range []func(*devicev1.DeviceAccessRevokedPayload){
		func(p *devicev1.DeviceAccessRevokedPayload) { p.DeviceId = idgen.NewString() },
		func(p *devicev1.DeviceAccessRevokedPayload) { p.ProductId = uuid.Nil.String() },
		func(p *devicev1.DeviceAccessRevokedPayload) { p.DeviceName = "bad.name" },
		func(p *devicev1.DeviceAccessRevokedPayload) { p.Revision++ },
		func(p *devicev1.DeviceAccessRevokedPayload) { p.CredentialRevision = 0 },
		func(p *devicev1.DeviceAccessRevokedPayload) { p.Reason = 0 },
	} {
		ev := sample(t, deviceRevoked)
		changePayload(t, ev, new(devicev1.DeviceAccessRevokedPayload), change)
		require.True(t, mq.IsPermanent(deliver(t, s[0].Handler, ev)))
	}
	for _, change := range []func(*pkiv1.CertificateRevokedPayload){
		func(p *pkiv1.CertificateRevokedPayload) { p.CertificateId = idgen.NewString() },
		func(p *pkiv1.CertificateRevokedPayload) { p.FingerprintSha256 = strings.ToUpper(p.FingerprintSha256) },
		func(p *pkiv1.CertificateRevokedPayload) { p.RevokeTime = nil },
		func(p *pkiv1.CertificateRevokedPayload) { p.IssuerId = "invalid" },
		func(p *pkiv1.CertificateRevokedPayload) { p.DeviceId = uuid.Nil.String() },
	} {
		ev := sample(t, certificateRevoked)
		changePayload(t, ev, new(pkiv1.CertificateRevokedPayload), change)
		require.True(t, mq.IsPermanent(deliver(t, s[1].Handler, ev)))
	}
	for _, change := range []func(*iamv1.TenantStateChangedPayload){
		func(p *iamv1.TenantStateChangedPayload) { p.Disabled = false },
		func(p *iamv1.TenantStateChangedPayload) { p.ChangeTime = nil },
	} {
		ev := sample(t, tenantDisabled)
		changePayload(t, ev, new(iamv1.TenantStateChangedPayload), change)
		require.True(t, mq.IsPermanent(deliver(t, s[2].Handler, ev)))
	}
	require.Empty(t, r.devices)
	require.Empty(t, r.certs)
	require.Empty(t, r.tenants)
}

func TestResetRetryAndStop(t *testing.T) {
	t.Parallel()
	d, r, clk := newDomainFixture()
	r.reject.Store(true)
	ctx, done := context.WithCancel(t.Context())
	defer done()
	notify := d.specs()[0].OnDeadLetter
	for range 10 {
		notify(ctx, "dead")
	}
	stopped := make(chan error, 1)
	go func() { stopped <- d.resetLoop(ctx) }()
	wait := func(n int32) {
		require.Eventually(t, func() bool { return r.resets.Load() == n && clk.Waiters() == 1 }, time.Second, time.Millisecond)
	}
	wait(1)
	for i, seconds := range []time.Duration{1, 2, 4, 8, 16, 30, 30} {
		clk.Advance(seconds*time.Second - time.Nanosecond)
		require.EqualValues(t, i+1, r.resets.Load())
		clk.Advance(time.Nanosecond)
		wait(int32(i + 2))
	}
	// 改写失败期间再次到达的死信仍然需要一次后续改写，第一次恢复后重置退避。
	notify(ctx, "followup")
	r.reject.Store(false)
	clk.Advance(30 * time.Second)
	require.Eventually(t, func() bool { return r.resets.Load() == 10 && clk.Waiters() == 0 }, time.Second, time.Millisecond)
	r.reject.Store(true)
	notify(ctx, "again")
	wait(11)
	done()
	require.NoError(t, receive(t, stopped))
	require.Zero(t, clk.Waiters())
}
