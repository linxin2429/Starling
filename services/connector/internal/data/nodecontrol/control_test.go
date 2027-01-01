package nodecontrol

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// record 以通道记录异步回调，只有测试主协程断言。
type record struct {
	controls     chan biz.Control
	devices      chan revoked
	certs        chan binding
	tenants      chan biz.Tenant
	gaps, resets atomic.Int32
	dead         chan string
	reject       atomic.Bool
	handle       func(ctx context.Context, c biz.Control) (biz.Outcome, int)
}

type revoked struct {
	device biz.Device
	reason biz.Reason
}

type binding struct {
	tenant, device      uuid.UUID
	fingerprint, issuer string
}

func newRecord() *record {
	return &record{
		controls: make(chan biz.Control, 32), devices: make(chan revoked, 16),
		certs: make(chan binding, 16), tenants: make(chan biz.Tenant, 16), dead: make(chan string, 8),
	}
}

func (r *record) HandleControl(ctx context.Context, c biz.Control) (biz.Outcome, int) {
	if r.handle != nil {
		return r.handle(ctx, c)
	}
	r.controls <- c
	if c.Action == biz.KickTenant {
		return biz.NotFound, 0
	}
	if c.Action == biz.Drain {
		return biz.Rejected, 0
	}
	return biz.Done, 1
}

func (r *record) RevokeDevice(_ context.Context, d biz.Device, reason biz.Reason) error {
	err := r.result()
	r.devices <- revoked{d, reason}
	return err
}

func (r *record) RevokeCertificate(_ context.Context, tenant, device uuid.UUID, fp, issuer string) error {
	r.certs <- binding{tenant, device, fp, issuer}
	return r.result()
}

func (r *record) Apply(_ context.Context, tenant biz.Tenant) error {
	r.tenants <- tenant
	return r.result()
}

func (r *record) OnGap(context.Context) error                  { r.gaps.Add(1); return r.result() }
func (r *record) OnDeadLetter(_ context.Context, class string) { r.dead <- class }
func (r *record) CoveredUntil(context.Context) (time.Time, error) {
	return time.Unix(121, 0), r.result()
}
func (r *record) ResetGenerations(context.Context) error { r.resets.Add(1); return r.result() }

func (r *record) result() error {
	if r.reject.Load() {
		return context.DeadlineExceeded
	}
	return nil
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case item := <-ch:
		return item
	case <-time.After(8 * time.Second):
		t.Fatal("等待节点控制超时")
		var zero T
		return zero
	}
}

func dependencies(clk clock.Clock) (*telemetry.Logger, *telemetry.Metrics) {
	return telemetry.NewLogger(slog.New(slog.DiscardHandler), clk), telemetry.New(prometheus.NewRegistry())
}

func dial(t *testing.T, url string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		require.NoError(t, conn.Close(ctx))
	})
	return conn
}

func controller(t *testing.T, node string, conn *mq.Conn) *Controller {
	t.Helper()
	clk := clock.Real()
	log, metrics := dependencies(clk)
	c, err := New(node, 2*time.Second, conn, clk, log, metrics)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		require.NoError(t, c.Drain(ctx))
	})
	return c
}

const clientID = "productK.device_1"

func controls() []biz.Control {
	tenant, device := idgen.New(), idgen.New()
	return []biz.Control{
		{Action: biz.KickSession, TenantID: tenant, ClientID: clientID, Epoch: 9, Reason: string(biz.SessionTakenOver)},
		{Action: biz.KickDevice, TenantID: tenant, DeviceID: device, Reason: string(biz.Kicked)},
		{Action: biz.KickDevice, TenantID: tenant, DeviceID: device, Reason: string(biz.Deleted), Revision: 3},
		{Action: biz.KickCertificate, TenantID: tenant, DeviceID: device, Reason: string(biz.CertificateRevoked), Fingerprint: strings.Repeat("a9", 32)},
		{Action: biz.KickTenant, TenantID: tenant, Reason: string(biz.Suspended)},
		{Action: biz.Drain, Reason: string(biz.NodeDrain)},
		{Action: biz.KickDevice, TenantID: tenant, DeviceID: device, Reason: string(biz.TopoRemoved), Revision: 4},
	}
}

func TestNodeControl(t *testing.T) {
	t.Parallel()
	exerciseControl(t, mqtest.RunServer(t))
}

func exerciseControl(t *testing.T, url string) {
	t.Helper()
	ctx := t.Context()
	local := controller(t, "node_a", dial(t, url))
	remote := controller(t, "node-b", dial(t, url))
	r := newRecord()
	require.Error(t, remote.Subscribe(ctx, nil))
	unready, err := remote.NewDomain(r, r)
	require.Error(t, err)
	require.Nil(t, unready)
	require.NoError(t, remote.Subscribe(ctx, r))
	require.Error(t, remote.Subscribe(ctx, r))
	cases := controls()
	require.Equal(t, biz.Rejected, local.Send(ctx, local.node, cases[0]))
	require.Equal(t, biz.Rejected, local.Send(ctx, "*.other", cases[0]))
	require.Equal(t, biz.Rejected, local.Send(ctx, remote.node, biz.Control{}))
	require.Equal(t, biz.NoResponder, local.Send(ctx, "other", cases[0]))
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	require.Equal(t, biz.Timeout, local.Send(stopped, remote.node, cases[0]))
	for _, req := range cases {
		want := biz.Done
		if req.Action == biz.KickTenant {
			want = biz.NotFound
		}
		if req.Action == biz.Drain {
			want = biz.Rejected
		}
		for _, sender := range []*Controller{local, remote} {
			require.Equal(t, want, sender.Send(ctx, remote.node, req), req.Action)
			require.Equal(t, req, receive(t, r.controls))
		}
	}
	counter := local.metrics.Kicks.WithLabelValues(string(biz.KickDevice), string(biz.Done))
	require.Equal(t, 3.0, promtest.ToFloat64(counter))
	require.NoError(t, remote.Drain(ctx))
	require.Equal(t, biz.NoResponder, local.Send(ctx, remote.node, cases[1]))
	require.Error(t, remote.Subscribe(ctx, r))
	require.NoError(t, remote.Drain(ctx))
}

func TestControlLifecycle(t *testing.T) {
	t.Parallel()
	conn := dial(t, mqtest.RunServer(t))
	l, m := dependencies(clock.Real())
	_, err := New("n.bad", time.Second, conn, clock.Real(), l, m)
	require.Error(t, err)
	_, err = New("node", time.Second, nil, clock.Real(), l, m)
	require.Error(t, err)
	c := controller(t, "node", conn)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, c.Subscribe(ctx, newRecord()), context.Canceled)
	require.NoError(t, c.Subscribe(t.Context(), newRecord()))
	_, err = c.NewDomain(nil, nil)
	require.Error(t, err)
}

type brokenPublisher struct{ calls int }

func (p *brokenPublisher) Request(context.Context, mq.Event) (*mq.Message, error) {
	return nil, errors.New("断开")
}

func (p *brokenPublisher) Reply(context.Context, *mq.Message, mq.Event) error {
	p.calls++
	return errors.New("断开")
}

func TestControlFailures(t *testing.T) {
	t.Parallel()
	clk := clock.Real()
	l, m := dependencies(clk)
	pub := new(brokenPublisher)
	c := &Controller{node: "n1", timeout: time.Second, clk: clk, pub: pub, log: l, metrics: m}
	ctx := t.Context()
	r := newRecord()
	req := controls()[0]
	require.Equal(t, biz.Timeout, c.Send(ctx, "n2", req))
	valid := requestMessage(t, req)
	valid.Reply = "dom.iam.tenant.disabled"
	c.handle(ctx, r, valid)
	require.Zero(t, pub.calls)
	valid.Reply = "_INBOX.node1.id"
	valid.Header.Set(mq.HeaderType, "iot.unknown.x.y.v1")
	c.handle(ctx, r, valid)
	require.Equal(t, 1, pub.calls)
	require.Empty(t, r.controls)
}

func makeMessage(t testing.TB, from string, ev mq.Event) *mq.Message {
	t.Helper()
	msg, err := mq.NewBuilder(from, clock.Real(), nil).Build(t.Context(), &ev)
	require.NoError(t, err)
	return &mq.Message{Header: msg.Header, Subject: msg.Subject, Data: msg.Data}
}

func requestMessage(t testing.TB, req biz.Control) *mq.Message {
	t.Helper()
	id := idgen.New()
	return makeMessage(t, service, mq.Event{
		ID: id, Subject: mq.NodeControlSubject("n1"), Tenant: req.TenantID, Type: mq.CETypeNodeControlRequested,
		Payload: encode(req, wireAction(req.Action), id, "n2"),
	})
}

func TestInvalidRequest(t *testing.T) {
	t.Parallel()
	all := controls()
	bad := []struct {
		index  int
		mutate func(*biz.Control)
	}{
		{0, func(c *biz.Control) { c.Epoch = 0 }},
		{0, func(c *biz.Control) { c.ClientID = "bad" }},
		{0, func(c *biz.Control) { c.DeviceID = idgen.New() }},
		{0, func(c *biz.Control) { c.Reason = string(biz.Kicked) }},
		{0, func(c *biz.Control) { c.TenantID = uuid.Nil }},
		{1, func(c *biz.Control) { c.Epoch = 7 }},
		{1, func(c *biz.Control) { c.Revision = 1 }},
		{1, func(c *biz.Control) { c.DeviceID = uuid.Nil }},
		{1, func(c *biz.Control) { c.Reason = string(biz.SessionTakenOver) }},
		{2, func(c *biz.Control) { c.Revision = 0 }},
		{3, func(c *biz.Control) { c.Fingerprint = strings.Repeat("AA", 32) }},
		{3, func(c *biz.Control) { c.Reason = string(biz.Kicked) }},
		{4, func(c *biz.Control) { c.Revision = 1 }},
		{4, func(c *biz.Control) { c.Reason = string(biz.NodeDrain) }},
		{5, func(c *biz.Control) { c.TenantID = idgen.New() }},
		{5, func(c *biz.Control) { c.Reason = string(biz.Suspended) }},
		{6, func(c *biz.Control) { c.Revision = 0 }},
	}
	for i, tc := range bad {
		c := all[tc.index]
		tc.mutate(&c)
		_, ok := decode(requestMessage(t, c), "n1")
		require.False(t, ok, "case %d", i)
	}
	for _, tenant := range []string{uuid.Nil.String(), idgen.NewString()} {
		m := requestMessage(t, all[0])
		m.Header.Set(mq.HeaderTenant, tenant)
		_, ok := decode(m, "n1")
		require.False(t, ok)
	}
	for _, tc := range []struct{ k, v string }{
		{mq.HeaderSource, "/iot/iam"},
		{mq.HeaderTenant, "garbage"},
		{mq.HeaderID, idgen.NewString()},
		{mq.HeaderMsgID, idgen.NewString()},
		{mq.HeaderTime, "bad"},
		{mq.HeaderReplay, "1"},
		{mq.HeaderContentType, "text/json"},
		{mq.HeaderSpecVersion, "wrong"},
	} {
		m := requestMessage(t, all[5])
		m.Header.Set(tc.k, tc.v)
		_, ok := decode(m, "n1")
		require.False(t, ok, tc.k)
	}
	m := requestMessage(t, all[1])
	m.Header.Add(mq.HeaderID, m.ID())
	_, ok := decode(m, "n1")
	require.False(t, ok)
}

func TestInvalidResult(t *testing.T) {
	t.Parallel()
	req := controls()[0]
	sent := encode(req, wireAction(req.Action), idgen.New(), "a")
	result := &eventv1.NodeControlResult{Id: sent.Id, Node: "b", Outcome: wireOutcome(biz.Done), Affected: 1}
	valid := makeMessage(t, service, mq.Event{
		Type: mq.CETypeNodeControlCompleted, Subject: mq.NodeControlSubject("b"), Tenant: req.TenantID, Payload: result,
	})
	require.Equal(t, biz.Done, readResult(valid, sent, "b"))
	require.Equal(t, biz.Timeout, readResult(valid, sent, "other"))
	wrong := proto.CloneOf(sent)
	wrong.Id = idgen.NewString()
	require.Equal(t, biz.Timeout, readResult(valid, wrong, "b"))
	valid.Header.Set(mq.HeaderTenant, idgen.NewString())
	require.Equal(t, biz.Timeout, readResult(valid, sent, "b"))
	valid.Header.Set(mq.HeaderTenant, req.TenantID.String())
	valid.Data = []byte{255}
	require.Equal(t, biz.Timeout, readResult(valid, sent, "b"))
	require.Equal(t, biz.Timeout, readResult(nil, sent, "b"))
}

// FuzzNodeControl 确认任意二进制报文最多造成拒绝，成功解码时动作和租户必须自洽。
func FuzzNodeControl(f *testing.F) {
	for _, req := range controls() {
		msg := requestMessage(f, req)
		f.Add(msg.ID(), optionalID(req.TenantID), msg.Data)
	}
	f.Add("", "", []byte{0xff})
	f.Fuzz(func(t *testing.T, id, tenant string, data []byte) {
		m := &mq.Message{Subject: mq.NodeControlSubject("n1"), Header: nats.Header{
			mq.HeaderID: {id}, mq.HeaderMsgID: {id}, mq.HeaderType: {mq.CETypeNodeControlRequested},
			mq.HeaderSource: {mq.SourceOf(service)}, mq.HeaderSpecVersion: {mq.SpecVersion},
			mq.HeaderContentType: {mq.ContentTypeProto}, mq.HeaderTime: {"2026-01-01T01:02:03.000Z"},
		}, Data: data}
		if tenant != "" {
			m.Header.Set(mq.HeaderTenant, tenant)
		}
		if req, ok := decode(m, "n1"); ok {
			require.NotEmpty(t, req.Action)
			require.Equal(t, tenant, optionalID(req.TenantID))
		}
	})
}
