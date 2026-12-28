package dispatch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/rollout"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/conf"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type mockLedger struct {
	mu                    sync.Mutex
	clk                   *clock.Fake
	offer                 biz.Offer
	hint                  bool
	claim                 biz.Claim
	material              biz.Material
	claims, gets, reports int
	reported              chan biz.Report
	failures              int
	blocked               string
}

func newMock() *mockLedger {
	now := time.Date(2026, 12, 26, 15, 4, 5, 0, time.UTC)
	m := biz.Material{
		TenantID: idgen.New().String(), DispatchID: idgen.New().String(), AttemptID: idgen.New().String(),
		TargetKey: bytes.Repeat([]byte{31}, 32), PolicyRevision: 1, CredentialRevision: 2,
		Channel: biz.SMTP, Operation: biz.Send, StartBefore: now.Add(time.Second), Deadline: now.Add(time.Hour),
	}
	m.Project(biz.Endpoint{Host: "smtp.example.org", Sender: "a@example.org", Username: "a", Password: uuid.NewV4().String()},
		biz.Content{Title: "测试", Text: "固定示例", Destination: "b@example.org"}, biz.QueryKey{})
	return &mockLedger{
		clk: clock.NewFake(now), material: m, hint: true, reported: make(chan biz.Report, 4),
		offer: biz.Offer{Lease: biz.Lease{
			TenantID: m.TenantID, JobID: idgen.New().String(),
			Generation: 1, ExpireTime: now.Add(30 * time.Second),
		}, TargetKey: m.TargetKey, Channel: m.Channel, Operation: m.Operation},
	}
}

func (m *mockLedger) Offer(context.Context) (biz.Offer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.blocked == "offer" {
		return biz.Offer{}, errors.New("internal-sensitive")
	}
	if !m.hint {
		return biz.Offer{}, nil
	}
	m.hint = false
	return m.offer, nil
}

func (m *mockLedger) Arm(_ context.Context, c biz.Claim) (biz.Grant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.blocked == "arm" || c.Lease != m.offer.Lease {
		return biz.Grant{}, errors.New("internal-sensitive")
	}
	m.claims++
	m.claim = c
	return biz.Grant{AttemptID: m.material.AttemptID, StartBefore: m.material.StartBefore}, nil
}

func (m *mockLedger) validate(t biz.Token) bool {
	sum := sha256.Sum256(t.Proof)
	return t.TenantID == m.material.TenantID && t.AttemptID == m.material.AttemptID && bytes.Equal(sum[:], m.claim.ProofHash)
}

func (m *mockLedger) Material(_ context.Context, t biz.Token) (biz.Material, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gets++
	if m.blocked == "material" || !m.validate(t) {
		return biz.Material{}, errors.New("internal-sensitive")
	}
	return m.material, nil
}

func (m *mockLedger) Report(_ context.Context, r biz.Report) (biz.Outcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.validate(r.Token) {
		return biz.Outcome{}, errors.New("wrong slot")
	}
	m.reports++
	r.Proof = bytes.Clone(r.Proof)
	m.reported <- r
	if m.reports <= m.failures {
		return biz.Outcome{}, errors.New("internal-sensitive")
	}
	return biz.Outcome{Result: r.Result}, nil
}

func identity(ctx context.Context) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{
		Type: principal.TypeService, ID: "notify-egress", IssuedBy: "notify-egress",
	})
}

type direct struct {
	v1.InternalServiceClient
	server *Server
}

func (d direct) GetDispatchOffer(ctx context.Context, r *v1.GetDispatchOfferRequest, _ ...grpc.CallOption) (
	*v1.GetDispatchOfferResponse, error,
) {
	return d.server.GetDispatchOffer(identity(ctx), r)
}

func (d direct) ArmDispatch(ctx context.Context, r *v1.ArmDispatchRequest, _ ...grpc.CallOption) (
	*v1.ArmDispatchResponse, error,
) {
	return d.server.ArmDispatch(identity(ctx), r)
}

func (d direct) GetDispatchMaterial(ctx context.Context, r *v1.GetDispatchMaterialRequest, _ ...grpc.CallOption) (
	*v1.GetDispatchMaterialResponse, error,
) {
	return d.server.GetDispatchMaterial(identity(ctx), r)
}

func (d direct) ReportDispatch(ctx context.Context, r *v1.ReportDispatchRequest, _ ...grpc.CallOption) (
	*v1.ReportDispatchResponse, error,
) {
	return d.server.ReportDispatch(identity(ctx), r)
}

func enabled() conf.EgressConfig {
	c := conf.DefaultEgressConfig()
	c.EnabledChannels = []string{"SMTP"}
	c.Targets = []egress.Target{{Host: "smtp.example.org", Port: 465, CIDRs: []string{"64.1.2.3"}}}
	return c
}

type submit struct {
	clk          *clock.Fake
	observations int
}

func (s *submit) Execute(_ context.Context, m biz.Material) biz.Observation {
	s.observations++
	return biz.Observation{
		Result: biz.Accepted, StartedAt: s.clk.Now(), ObservedAt: s.clk.Now(),
		Evidence: biz.Evidence{Kind: "RELAY_ACCEPTED", TargetKey: m.TargetKey},
	}
}

func TestSlotOwnsOneObservation(t *testing.T) {
	t.Parallel()
	m := newMock()
	m.failures = 2
	x := &submit{clk: m.clk}
	w, err := NewWorker(enabled(), direct{server: NewServer(m)}, x, m.clk, testGate(t))
	require.NoError(t, err)
	require.Equal(t, "notify-egress", w.Name())
	require.Error(t, w.Check(t.Context()))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	select {
	case report := <-m.reported:
		cancel()
		require.NoError(t, <-done)
		require.Len(t, m.reported, 2)
		require.Equal(t, report, <-m.reported)
		require.Equal(t, report, <-m.reported)
		require.Equal(t, biz.Accepted, report.Result)
		require.True(t, biz.RequestID(report.RequestID))
	case <-clock.Real().After(5 * time.Second):
		cancel()
		<-done
		t.Fatal("未收到固定观测")
	}
	require.NoError(t, w.Check(t.Context()))
	m.clk.Advance(time.Minute)
	require.Error(t, w.Check(t.Context()))
	require.Equal(t, 1, m.claims)
	require.Equal(t, 1, m.gets)
	require.Equal(t, 1, x.observations)
	require.Equal(t, 3, m.reports)
}

func TestAuthorizationAndValidation(t *testing.T) {
	t.Parallel()
	m := newMock()
	s := NewServer(m)
	for _, p := range []*principal.Principal{
		{Type: principal.TypeUser, ID: "notify-egress", IssuedBy: "notify-egress"},
		{Type: principal.TypeService, ID: "notify-egress", IssuedBy: "apigw"},
		{Type: principal.TypeService, ID: "rule", IssuedBy: "rule"},
		{Type: principal.TypeService, ID: "notify-egress", IssuedBy: "notify-egress", TenantID: m.offer.TenantID},
	} {
		ctx := principal.WithPrincipal(t.Context(), p)
		_, err := s.GetDispatchOffer(ctx, nil)
		require.Error(t, err)
		_, err = s.ArmDispatch(ctx, nil)
		require.Error(t, err)
		_, err = s.GetDispatchMaterial(ctx, nil)
		require.Error(t, err)
		_, err = s.ReportDispatch(ctx, nil)
		require.Error(t, err)
	}
	ctx := identity(t.Context())
	_, err := s.ArmDispatch(ctx, nil)
	require.Error(t, err)
	_, err = s.ArmDispatch(ctx, &v1.ArmDispatchRequest{OfferExpireTime: stamp(m.offer.ExpireTime)})
	require.Error(t, err)
	_, err = s.GetDispatchMaterial(ctx, nil)
	require.Error(t, err)
	_, err = s.ReportDispatch(ctx, nil)
	require.Error(t, err)
	_, err = s.ReportDispatch(ctx, &v1.ReportDispatchRequest{ObservedTime: stamp(m.clk.Now()), Evidence: []byte("bad")})
	require.Error(t, err)
	_, err = s.ReportDispatch(ctx, &v1.ReportDispatchRequest{ObservedTime: stamp(m.clk.Now()), Evidence: []byte("{}")})
	require.Error(t, err)
	require.Equal(t, requestID("", m.offer.TargetKey), requestID("", m.offer.TargetKey))
}

func TestNoMaterialReplayOrBodyLeak(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"offer", "arm", "material", "report", "sensitive", "mismatch"} {
		m := newMock()
		m.blocked = failure
		switch failure {
		case "sensitive":
			m.material.Endpoint.ReceiptKey = []byte("must not leave")
		case "mismatch":
			m.material.Channel = biz.AliSMS
		case "report":
			m.failures = 3
		}
		x := &submit{clk: m.clk}
		w, err := NewWorker(enabled(), direct{server: NewServer(m)}, x, m.clk, testGate(t))
		require.NoError(t, err)
		o, err := w.next(t.Context())
		if err == nil {
			err = w.runOne(t.Context(), o)
		}
		require.Error(t, err)
		require.NotContains(t, err.Error(), "internal-sensitive")
		require.LessOrEqual(t, m.gets, 1)
		if failure == "report" {
			require.Equal(t, 1, x.observations)
		} else {
			require.Zero(t, x.observations)
		}
	}
}

func TestSlotsDoNotBorrow(t *testing.T) {
	t.Parallel()
	c := enabled()
	c.SendSlots = 8
	c.QuerySlots, c.ProbeSlots = 1, 1
	s := newSlots(c)
	o := newMock().offer
	for _, op := range []biz.Operation{biz.Send, biz.Query, biz.Probe} {
		o.Operation = op
		require.True(t, s.take(o))
		require.False(t, s.take(o))
	}
	require.False(t, s.available())
	for _, op := range []biz.Operation{biz.Send, biz.Query, biz.Probe} {
		o.Operation = op
		s.release(o)
		require.True(t, s.available())
	}
	o.Operation = "UNSUPPORTED"
	require.False(t, s.take(o))
	o.Channel = biz.Webhook
	require.False(t, s.take(o))
	s = newSlots(enabled())
	o = newMock().offer
	require.True(t, s.take(o))
	require.True(t, s.take(o))
	require.False(t, s.take(o))
	s.release(o)
	s.release(o)
	require.Empty(t, s.targets)
	require.Empty(t, s.tenants)
}

func testGate(t *testing.T) rollout.Gate {
	t.Helper()
	gate, err := rollout.Config{Internal: "*", External: "*"}.Compile("test")
	require.NoError(t, err)
	return gate
}

func TestWorkerRollout(t *testing.T) {
	t.Parallel()
	m := newMock()
	x := &submit{clk: m.clk}
	worker, err := NewWorker(enabled(), direct{server: NewServer(m)}, x, m.clk, rollout.Gate{})
	require.NoError(t, err)
	offer, err := worker.next(t.Context())
	require.NoError(t, err)
	require.Empty(t, offer)
	require.Error(t, worker.runOne(t.Context(), m.offer))
	require.Zero(t, x.observations)
	require.Zero(t, m.claims)
	m.hint = true
	m.offer.Operation = biz.Query
	offer, err = worker.next(t.Context())
	require.NoError(t, err)
	require.Equal(t, m.offer, offer)
	m.hint = true
	m.offer.Operation = biz.Send
	worker.gate, err = rollout.Config{Internal: m.offer.TenantID, External: m.offer.TenantID}.Compile("prod")
	require.NoError(t, err)
	offer, err = worker.next(t.Context())
	require.NoError(t, err)
	require.NoError(t, worker.runOne(t.Context(), offer))
	require.Equal(t, 1, x.observations)
}
