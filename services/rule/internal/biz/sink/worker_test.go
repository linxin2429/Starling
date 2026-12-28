package sink

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

type workerFake struct {
	lease                              Lease
	material                           Material
	permitErr, startErr, errorOnReport error
	started, sent, settled             int
	state                              string
	advance                            func()
}

func newWorker() (*Worker, *workerFake) {
	now := time.Unix(1800000000, 0)
	d := sample(Webhook)
	fake := &workerFake{
		lease: NewLease("tenant", "north", "target", "work", Send, 3, now, now.Add(time.Minute)),
		material: Material{
			TenantID: "tenant", TargetID: "target", Purpose: Send, Config: d, Credential: credential(),
			Payload: []byte("frozen"), Digest: sha256.Sum256([]byte("frozen")), Size: 6, Authorization: [32]byte{1},
			CredentialVersion: 1, Policy: 9, Revision: 1, PermitUntil: now.Add(time.Second),
			Deadline: now.Add(time.Minute),
		},
	}
	fake.lease.ActionID, fake.lease.TargetRevision = "action", 1
	fake.material.ActionID = "action"
	fake.material.Signature = "t=1800000000,v1=" + strings.Repeat("a", 64)
	return &Worker{
		Store: fake, Permits: fake, Adapter: fake, Clock: clock.NewFake(now),
		Registry: Registry{"tenant": routeFor(d)}, Observe: fake,
		External: func(tenant string) bool { return tenant == "tenant" },
	}, fake
}

func (f *workerFake) Claim(context.Context, string, bool) (Lease, bool, error) {
	return f.lease, true, nil
}

func (f *workerFake) Permit(context.Context, Lease) (*Material, error) {
	return &f.material, f.permitErr
}

func (f *workerFake) Start(context.Context, Lease, time.Time) error {
	f.started++
	if f.advance != nil {
		f.advance()
	}
	return f.startErr
}

func (f *workerFake) Settle(_ context.Context, _ Lease, o Outcome) error {
	f.settled++
	f.state = o.Kind
	return f.errorOnReport
}
func (*workerFake) Late(context.Context, string, time.Duration)                 {}
func (*workerFake) SinkAuthorization(context.Context, string)                   {}
func (*workerFake) SinkDuration(context.Context, string, string, time.Duration) {}
func (*workerFake) SinkAttempt(context.Context, string, string)                 {}
func (*workerFake) SinkDispatch(context.Context, string, string)                {}

func (f *workerFake) Do(ctx context.Context, _ *Material, start func(context.Context) error) Outcome {
	if err := start(ctx); err != nil {
		return Outcome{Kind: Deferred}
	}
	f.sent++
	if !errors.Is(start(ctx), ErrConflict) {
		return Outcome{Kind: Ambiguous}
	}
	return Result(Confirmed, "ACK", []byte("ok"))
}

func TestWorkerChecksBeforeStarting(t *testing.T) {
	for _, tc := range []struct {
		name, expect string
		start, send  int
		change       func(*workerFake)
	}{
		{"valid", Confirmed, 1, 1, func(*workerFake) {}},
		{"revoked", Revoked, 0, 0, func(f *workerFake) { f.permitErr = ErrDenied }},
		{"dependency", Deferred, 0, 0, func(f *workerFake) { f.permitErr = ErrUnavailable }},
		{"expired", Deferred, 0, 0, func(f *workerFake) { f.material.PermitUntil = f.lease.Created }},
		{"tampered", Revoked, 0, 0, func(f *workerFake) { f.material.Payload[0] = 'a' }},
		{"signature", Revoked, 0, 0, func(f *workerFake) { f.material.Signature += "\r\n" }},
		{"swapped", Revoked, 0, 0, func(f *workerFake) { f.material.ActionID = "other" }},
		{"revision", Revoked, 0, 0, func(f *workerFake) { f.material.Revision++ }},
		{"version", Revoked, 0, 0, func(f *workerFake) { f.material.Policy++ }},
		{"host", Revoked, 0, 0, func(f *workerFake) { f.material.Config.Host = "alternate.example.org" }},
		{"race", Deferred, 1, 0, func(f *workerFake) { f.startErr = ErrConflict }},
		{"lost-result", Confirmed, 1, 1, func(f *workerFake) { f.errorOnReport = ErrConflict }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, f := newWorker()
			tc.change(f)
			ok, err := w.Step(t.Context(), "tenant", false)
			require.True(t, ok)
			require.ErrorIs(t, err, f.errorOnReport)
			require.Equal(t, tc.start, f.started)
			require.Equal(t, tc.send, f.sent)
			require.Equal(t, 1, f.settled)
			require.Equal(t, tc.expect, f.state)
			if f.permitErr == nil {
				require.Nil(t, f.material.Credential.SigningKey)
			}
		})
	}
}

func TestNoSubscribersIsConfirmedAndAlerted(t *testing.T) {
	o := Outcome{Kind: Confirmed, Protocol: MQTT, Reason: "NO_SUBSCRIBERS"}
	require.Equal(t, "no_subscribers", o.label())
	o.Protocol = Webhook
	require.Equal(t, "ok", o.label())
}

func TestWorkerNoCrossTenantOrLateStart(t *testing.T) {
	w, f := newWorker()
	_, err := w.Step(t.Context(), "another", false)
	require.ErrorIs(t, err, ErrDenied)
	clk := clock.NewFake(f.lease.Created)
	w.Clock = clk
	f.advance = func() { clk.Advance(time.Second) }
	_, err = w.Step(t.Context(), "tenant", false)
	require.NoError(t, err)
	require.Equal(t, Deferred, f.state)
	require.Zero(t, f.sent)
}

func TestSerializeSnapshot(t *testing.T) {
	for _, protocol := range []string{Webhook, Redis, S3} {
		d := sample(protocol)
		data, err := Encode(d)
		require.NoError(t, err)
		var decoded Destination
		require.NoError(t, Decode(data, &decoded))
		got, err := Encode(decoded)
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
}

type watchingClock struct {
	*clock.Fake
	ready chan struct{}
}

func (c *watchingClock) NewTicker(d time.Duration) clock.Ticker {
	ticker := c.Fake.NewTicker(d)
	close(c.ready)
	return ticker
}

type revokingAdapter struct {
	*workerFake
	clock       *watchingClock
	result      string
	startedOnce bool
	denied      error
}

func (a *revokingAdapter) CheckLease(context.Context, Lease) error { return a.denied }

func (a *revokingAdapter) Do(ctx context.Context, _ *Material, start func(context.Context) error) Outcome {
	if a.startedOnce && start(ctx) != nil {
		return Result(Deferred, "DENIED", nil)
	}
	select {
	case <-ctx.Done():
		return Result(Deferred, "TIMEOUT", nil)
	case <-a.clock.ready:
	}
	a.clock.Advance(100 * time.Millisecond)
	<-ctx.Done()
	return Result(a.result, "DISCONNECTED", nil)
}

func TestCancelOnLeaseLoss(t *testing.T) {
	for _, tc := range []struct {
		kind, want string
		started    bool
		err        error
	}{
		{Deferred, Revoked, false, ErrDenied},
		{Rejected, Deferred, false, ErrUnavailable},
		{Ambiguous, Ambiguous, true, ErrDenied},
		{Confirmed, Confirmed, true, ErrDenied},
	} {
		w, f := newWorker()
		clk := &watchingClock{Fake: clock.NewFake(f.lease.Created), ready: make(chan struct{})}
		adapter := &revokingAdapter{workerFake: f, clock: clk, result: tc.kind, startedOnce: tc.started, denied: tc.err}
		w.Adapter, w.Store, w.Clock = adapter, adapter, clk
		require.NoError(t, w.Process(t.Context(), "tenant", false, f.lease))
		require.Equal(t, tc.want, f.state)
		require.Equal(t, tc.started, f.started == 1)
		require.Zero(t, clk.Waiters())
	}
	require.Equal(t, "timeout", reportCode(context.DeadlineExceeded))
	require.Equal(t, "error", reportCode(ErrConflict))
}
