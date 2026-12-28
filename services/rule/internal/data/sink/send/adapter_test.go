package send

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func testAttempt(protocol, purpose string) *attempt {
	now := time.Date(2026, time.December, 31, 12, 35, 0, 0, time.UTC)
	d := biz.Destination{
		Protocol: protocol, Host: "target.example.org", Port: biz.PortFor(protocol), VerificationID: "audit",
		Path: "/reports", Topic: "coolers", VHost: "/", Exchange: "events", RoutingKey: "cooler.temperature",
		Stream: "EXTERNAL", Subject: "reports.cold", Prefix: "cold", Database: "archive", Table: "daily",
		Index: "alerts", Org: "sales", Bucket: "records", Measurement: "temp", Region: "test-1",
		ProbeKey: "cold/probe", SchemaRevision: 1,
		Projection: []biz.Projection{{SourcePath: "sensors.temp", OutputName: "temperature", ScalarType: "DOUBLE"}},
	}
	d.Normalize()
	c := biz.Credential{
		Scheme: "account", Login: "publisher", Secret: []byte(rand.Text()),
		SigningKey: []byte(rand.Text() + rand.Text()),
	}
	switch protocol {
	case biz.S3:
		d.DedupMode, d.DedupRetention = biz.Conditional, biz.EvidenceWindow
		c.Scheme = "access_key"
	case biz.Elastic, biz.Influx:
		c.Scheme = "token"
	case biz.Kafka:
		c.Scheme = "certificate"
		c.Chain = []byte("test")
	}
	m := &biz.Material{
		Config: d, Credential: c, Revision: 2, Policy: 9, TenantID: idgen.NewString(), TargetID: idgen.NewString(),
		ActionID: idgen.NewString(), Purpose: purpose, PermitUntil: now.Add(time.Second), Deadline: now.Add(time.Hour),
		EventTime: now, WriteTime: now.Add(8 * time.Second), Payload: []byte(`{"value":21.7}`),
		PartitionKey: sha256.Sum256([]byte("device-7")),
	}
	m.Digest = sha256.Sum256(m.Payload)
	m.Size = int32(len(m.Payload))
	m.Signature = egress.Sign(c.SigningKey, now, m.Payload)
	if purpose != biz.Send {
		m.Payload = nil
	}
	return &attempt{
		m: m, allowed: func(tenant string) bool { return tenant == m.TenantID }, start: func(context.Context) error { return nil },
		clock: clock.NewFake(now), phases: phases{at: now},
	}
}

type denyDNS struct{}

func (denyDNS) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
}

func deniedClient(t *testing.T, d *biz.Destination) *egress.Client {
	t.Helper()
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Policy = egress.PolicyConfig{
		AllowedPorts: []int{d.Port},
		Targets:      []egress.Target{{Host: d.Host, Port: d.Port, CIDRs: []string{"127.0.0.1/32"}}},
	}
	c, err := egress.NewClient(cfg, egress.WithResolver(denyDNS{}))
	require.NoError(t, err)
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func TestNoImplicitDial(t *testing.T) {
	for _, protocol := range []string{
		biz.Webhook, biz.S3, biz.Elastic, biz.Influx, biz.TDengine, biz.ClickHouse,
		biz.MQTT, biz.Redis, biz.NATS, biz.Rabbit, biz.Postgres, biz.MySQL, biz.Kafka,
	} {
		t.Run(protocol, func(t *testing.T) {
			a := testAttempt(protocol, biz.ProbeOnly)
			d := &a.m.Config
			require.NoError(t, d.Validate())
			a.client = deniedClient(t, d)
			ctx := a.guard(t.Context())
			o := a.run(ctx)
			require.NotEqual(t, biz.Confirmed, o.Kind)
			require.False(t, a.started.Load())
			a.m.PermitUntil = a.clock.Now()
			require.Equal(t, biz.Deferred, a.run(ctx).Kind)
			_, err := a.raw(ctx, d.Host)
			require.ErrorIs(t, err, egress.ErrNoPermit)
		})
	}
}

func TestPolicyAndPermit(t *testing.T) {
	a := testAttempt(biz.Webhook, biz.ProbeOnly)
	d := &a.m.Config
	adapter := Adapter{Clock: a.clock, External: a.allowed}
	ctx := t.Context()
	o := adapter.Do(ctx, a.m, a.start)
	require.Equal(t, biz.PolicyBlocked, o.Kind)
	require.Len(t, o.Phases, 6)
	require.Equal(t, "FAILED", o.Phases[policy].State)
	require.Equal(t, "NOT_RUN", o.Phases[tcp].State)
	adapter.Registry = biz.Registry{a.m.TenantID: {PolicyRevision: a.m.Policy, Endpoints: []biz.Endpoint{{
		Protocol: d.Protocol, Host: d.Host, Port: d.Port, Verified: true, VerificationID: d.VerificationID,
		Resources: []string{d.Resource()}, CIDRs: []string{"198.51.100.0/24"},
	}}}}
	require.NoError(t, a.begin(ctx))
	require.ErrorIs(t, a.begin(ctx), egress.ErrNoPermit)
	a.m.PermitUntil = a.clock.Now()
	o = adapter.Do(ctx, a.m, a.start)
	require.Equal(t, biz.Deferred, o.Kind)
	require.Equal(t, "PASSED", o.Phases[policy].State)
	a.m.PermitUntil = a.clock.Now().Add(time.Second)
	a.m.Purpose = biz.Send
	require.Equal(t, biz.Ambiguous, a.failure(io.EOF).Kind)
	a = testAttempt(biz.Webhook, biz.ProbeOnly)
	a.start = func(context.Context) error { return biz.ErrDenied }
	require.ErrorIs(t, a.begin(ctx), egress.ErrNoPermit)
	a.start = func(context.Context) error { a.m.PermitUntil = a.clock.Now(); return nil }
	require.ErrorIs(t, a.begin(ctx), egress.ErrNoPermit)
	require.Equal(t, biz.PolicyBlocked, a.failure(x509.HostnameError{}).Kind)
	require.Equal(t, biz.PolicyBlocked, a.failure(&tls.CertificateVerificationError{}).Kind)
	require.Equal(t, biz.Retryable, a.failure(io.EOF).Kind)
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, a.begin(stopped), context.Canceled)
	o = outcome(biz.Confirmed, "ok")
	a.phases.finish(a.clock.Now(), &o)
	for _, phase := range o.Phases {
		require.Equal(t, "PASSED", phase.State)
	}
}

type wire struct {
	input  io.Reader
	output bytes.Buffer
}

func (w *wire) Read(b []byte) (int, error)  { return w.input.Read(b) }
func (w *wire) Write(b []byte) (int, error) { return w.output.Write(b) }

func script(frames ...[]byte) (*session, *bytes.Buffer) {
	exchange := &wire{input: bytes.NewReader(bytes.Join(frames, nil))}
	return newSession(exchange), &exchange.output
}

func TestSessionAndDatabaseGuards(t *testing.T) {
	s, _ := script([]byte("bad\n"))
	_, err := s.line()
	require.ErrorIs(t, err, errFrame)
	_, err = s.read(-1)
	require.ErrorIs(t, err, errFrame)
	require.ErrorIs(t, s.write(nil), errFrame)
	a := testAttempt(biz.Postgres, biz.Send)
	ctx := t.Context()
	dial := a.dbDial(ctx)
	_, err = dial(ctx, "unix", "/db")
	require.ErrorIs(t, err, egress.ErrBlocked)
	addr := net.JoinHostPort(a.m.Config.Host, strconv.Itoa(a.m.Config.Port))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = dial(canceled, "tcp", addr)
	require.ErrorIs(t, err, context.Canceled)
	_, err = dial(ctx, "tcp", addr)
	require.ErrorIs(t, err, egress.ErrBlocked)
	left, right := net.Pipe()
	t.Cleanup(func() { require.NoError(t, left.Close()); require.NoError(t, right.Close()) })
	require.ErrorIs(t, a.handshake(ctx, left), egress.ErrBlocked)
	c := &dbConn{Conn: left, clock: a.clock.Now, permit: a.clock.Now()}
	_, err = c.Write([]byte("data"))
	require.ErrorIs(t, err, egress.ErrNoPermit)
	_, err = c.Read(make([]byte, 4))
	require.ErrorIs(t, err, errFrame)
	c.left = 2
	require.NoError(t, right.Close())
	_, err = c.Read(make([]byte, 4))
	require.ErrorIs(t, err, io.EOF)
	secured, err := a.tlsConfig(a.m.Config.Host)
	require.NoError(t, err)
	require.Equal(t, uint16(tls.VersionTLS12), secured.MinVersion)
	require.False(t, secured.InsecureSkipVerify)
	require.Equal(t, a.m.Config.Host, secured.ServerName)
}

func TestDriverConfiguration(t *testing.T) {
	t.Setenv("PGHOST", "unapproved.invalid")
	t.Setenv("PGSSLMODE", "disable")
	t.Setenv("PGOPTIONS", "-c statement_timeout=0")
	a := testAttempt(biz.Postgres, biz.ProbeOnly)
	cfg, err := a.pgConfig(t.Context())
	require.NoError(t, err)
	require.Equal(t, a.m.Config.Host, cfg.Host)
	require.Empty(t, cfg.Fallbacks)
	require.Equal(t, "require", cfg.ChannelBinding)
	require.Equal(t, "scram-sha-256", cfg.RequireAuth)
	require.Equal(t, a.m.Config.Host, cfg.TLSConfig.ServerName)
	require.Equal(t, "pg_catalog", cfg.RuntimeParams["search_path"])
	require.NotContains(t, cfg.RuntimeParams, "options")
	hosts, err := cfg.LookupFunc(t.Context(), cfg.Host)
	require.NoError(t, err)
	require.Equal(t, []string{cfg.Host}, hosts)
	_, err = cfg.LookupFunc(t.Context(), "unapproved.invalid")
	require.ErrorIs(t, err, egress.ErrBlocked)
	a = testAttempt(biz.MySQL, biz.ProbeOnly)
	dbCfg, err := a.mysqlConfig(t.Context())
	require.NoError(t, err)
	require.Equal(t, "tcp", dbCfg.Net)
	require.Equal(t, a.m.Config.Host, dbCfg.TLS.ServerName)
	require.False(t, dbCfg.MultiStatements || dbCfg.AllowAllFiles ||
		dbCfg.AllowFallbackToPlaintext || dbCfg.InterpolateParams)
	require.False(t, dbCfg.AllowCleartextPasswords)
	require.True(t, dbCfg.RejectReadOnly)
}

type spyDuration struct {
	biz.Observer
	phases map[string]time.Duration
}

func (s *spyDuration) SinkDuration(_ context.Context, protocol, stage string, d time.Duration) {
	s.phases[protocol+"/"+stage] = d
}

func TestAttemptDurationsAndClose(t *testing.T) {
	a := testAttempt(biz.Webhook, biz.Send)
	clk := clock.NewFake(a.clock.Now())
	a.clock = clk
	spy := &spyDuration{phases: map[string]time.Duration{}}
	a.observe(t.Context(), spy, clk.Now())
	require.Empty(t, spy.phases)
	a.pass(policy)
	for _, phase := range []int{dns, tcp, tlsHandshake} {
		clk.Advance(time.Millisecond)
		a.pass(phase)
	}
	require.NoError(t, a.begin(t.Context()))
	clk.Advance(7 * time.Millisecond)
	a.observe(t.Context(), spy, clk.Now())
	require.Equal(t, 3*time.Millisecond, spy.phases["https/connect"])
	require.Equal(t, 7*time.Millisecond, spy.phases["https/confirm"])
	server, client := net.Pipe()
	defer func() { _ = server.Close() }()
	stopped := false
	c := ownedConn{Conn: client, stop: func() bool { stopped = true; return true }}
	require.NoError(t, c.Close())
	require.True(t, stopped)
}
