//go:build sinkvectors

package send

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

const (
	inside  = "64.6.9.92"
	outside = "64.6.9.93"
)

type vectorDNS struct {
	answer []netip.Addr
	count  atomic.Int64
}

func (r *vectorDNS) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	r.count.Add(1)
	return r.answer, nil
}

// 每轮生成新的信任根。不落私钥，不修改宿主 CA。
func vectorCert(t *testing.T) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	now := clock.Real().Now()
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "target.example.org"},
		DNSNames:  []string{"target.example.org"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, pub, key)
	require.NoError(t, err)
	trust := filepath.Join(t.TempDir(), "trust.crt")
	require.NoError(t, os.WriteFile(trust, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	t.Setenv("SSL_CERT_FILE", trust)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

type vectorReceiver struct {
	connections, requests, receipts, malformed atomic.Int64
	seen                                       sync.Map
	protocol                                   atomic.Pointer[biz.Material]
	mode                                       atomic.Value
	expected                                   *biz.Material
	now                                        time.Time
}

func vectorServer(t *testing.T, ip string, cert tls.Certificate, a *attempt) *vectorReceiver {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp4", net.JoinHostPort(ip, "443"))
	require.NoError(t, err)
	r := &vectorReceiver{expected: a.m, now: a.clock.Now()}
	srv := &httptest.Server{
		Listener: listener, Config: &http.Server{
			Handler: r, ReadHeaderTimeout: 2 * time.Second,
			ConnState: func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					r.connections.Add(1)
				}
			},
		},
		TLS: &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}},
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return r
}

func (v *vectorReceiver) valid(r *http.Request, body []byte) bool {
	m := v.expected
	if r.Method != http.MethodPost || r.URL.RequestURI() != m.Config.Path || r.TLS == nil ||
		r.TLS.ServerName != "target.example.org" || r.Header.Get(egress.HeaderMessageID) != m.ActionID ||
		!bytes.Equal(body, m.Payload) || bytes.Contains(body, []byte("secret")) {
		return false
	}
	for _, k := range []string{"Authorization", "Cookie", "traceparent", "tracestate", "baggage", "X-Forwarded-For", "X-Tenant-Id"} {
		if r.Header.Get(k) != "" {
			return false
		}
	}
	return egress.VerifySignature(r.Header.Get(egress.HeaderSignature), m.Credential.SigningKey, body, v.now, 5*time.Minute) == nil
}

func (v *vectorReceiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	v.requests.Add(1)
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	if m := v.protocol.Load(); m != nil && err == nil {
		v.acceptProtocol(w, r, m, body)
		return
	}
	if err != nil || !v.valid(r, body) {
		v.malformed.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch v.mode.Load() {
	case "reject":
		w.WriteHeader(http.StatusBadRequest)
	case "local":
		w.Header().Set("Location", "/reports")
		w.WriteHeader(http.StatusPermanentRedirect)
	case "redirect":
		w.Header().Set("Location", "https://outside.example.org/private")
		w.WriteHeader(http.StatusTemporaryRedirect)
	case "downgrade":
		w.Header().Set("Location", "http://target.example.org/")
		w.WriteHeader(http.StatusMovedPermanently)
	case "large":
		_, _ = w.Write(make([]byte, 256<<10+1))
	case "header":
		w.Header().Set("X-Oversized", strings.Repeat("a", 16<<10+1))
		w.WriteHeader(http.StatusOK)
	case "timeout":
		<-r.Context().Done()
	default:
		id := r.Header.Get(egress.HeaderMessageID)
		got, dup := v.seen.LoadOrStore(id, sha256.Sum256(body))
		if !dup {
			v.receipts.Add(1)
		}
		if got != v.expected.Digest {
			v.malformed.Add(1)
		}
		if v.mode.Load() == "drop" {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

type closedDelivery struct {
	adapter   Adapter
	a         *attempt
	resolver  *vectorDNS
	meter     *prometheus.Registry
	good, bad *vectorReceiver
	starts    atomic.Int64
}

func (v *closedDelivery) send(t *testing.T, ip string, answers ...string) biz.Outcome {
	t.Helper()
	m := v.a.m
	d := &m.Config
	v.adapter.Registry = biz.Registry{m.TenantID: {PolicyRevision: m.Policy, Endpoints: []biz.Endpoint{{
		Protocol: d.Protocol, Host: d.Host, Port: d.Port, Verified: true, VerificationID: d.VerificationID,
		Resources: []string{d.Resource()}, CIDRs: []string{ip + "/32"},
	}}}}
	v.resolver.answer = nil
	for _, s := range answers {
		v.resolver.answer = append(v.resolver.answer, netip.MustParseAddr(s))
	}
	return v.adapter.Do(t.Context(), m, func(ctx context.Context) error {
		v.starts.Add(1)
		return v.a.start(ctx)
	})
}

func (v *closedDelivery) blocked(t *testing.T) float64 {
	t.Helper()
	families, err := v.meter.Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() == "iot_egress_blocked_total" {
			for _, x := range family.GetMetric() {
				total += x.GetCounter().GetValue()
			}
		}
	}
	return total
}

func (v *closedDelivery) exercisePolicy(t *testing.T) {
	t.Helper()
	v.good.mode.Store("retry")
	denied := v.blocked(t)
	for range 3 {
		require.Equal(t, biz.Confirmed, v.send(t, inside, inside).Kind)
		sent := v.starts.Load()
		dialed := v.good.connections.Load()
		for _, dns := range [][]string{
			{outside},
			{inside, outside},
			{inside, "::1"},
			{"127.0.0.1"},
			{"169.254.169.254"},
			{"10.2.3.4"},
			{"198.51.100.1"},
			{"224.1.1.1"},
			{"::ffff:10.1.2.3"},
			{"::ffff:127.0.0.1"},
			{"fc00::1"},
		} {
			require.Equal(t, biz.PolicyBlocked, v.send(t, inside, dns...).Kind, "%s", dns)
			denied++
		}
		require.Equal(t, dialed, v.good.connections.Load())
		require.Equal(t, sent, v.starts.Load())
		require.InDelta(t, denied, v.blocked(t), 0.01)
	}
	require.GreaterOrEqual(t, v.resolver.count.Load(), int64(27))
	sent := v.starts.Load()
	req := v.good.requests.Load()
	v.a.m.Config.Host = "other.example.org"
	require.Equal(t, biz.PolicyBlocked, v.send(t, inside, inside).Kind)
	v.a.m.Config.Host = "target.example.org"
	v.a.start = func(context.Context) error { return biz.ErrDenied }
	require.Equal(t, biz.Deferred, v.send(t, inside, inside).Kind)
	v.a.m.PermitUntil = v.a.clock.Now()
	require.Equal(t, biz.Deferred, v.send(t, inside, inside).Kind)
	require.Equal(t, sent+1, v.starts.Load())
	require.Equal(t, req, v.good.requests.Load())
}

func (v *closedDelivery) exerciseDelivery(t *testing.T) {
	t.Helper()
	for _, tc := range []struct{ mode, kind string }{
		{"drop", biz.Ambiguous},
		{"retry", biz.Confirmed},
		{"reject", biz.Rejected},
		{"local", biz.PolicyBlocked},
		{"redirect", biz.PolicyBlocked},
		{"downgrade", biz.PolicyBlocked},
		{"large", biz.Ambiguous},
		{"header", biz.Ambiguous},
		{"timeout", biz.Ambiguous},
	} {
		v.good.mode.Store(tc.mode)
		before := v.good.requests.Load()
		if tc.mode == "timeout" {
			v.a.m.Config.RequestTimeout = 500 * time.Millisecond
		}
		got := v.send(t, inside, inside)
		v.a.m.Config.RequestTimeout = time.Second
		require.Equal(t, tc.kind, got.Kind, "%s (%s)", tc.mode, got.Reason)
		require.Equal(t, before+1, v.good.requests.Load())
		require.Equal(t, int64(1), v.good.receipts.Load())
	}
}

// TestIsolatedDelivery 仅由 TestHTTPSInClosedNetwork 在网络隔离容器内启动。
func TestIsolatedDelivery(t *testing.T) {
	require.Equal(t, 1, os.Getpid(), "只允许在独立容器运行")
	ifaces, err := net.Interfaces()
	require.NoError(t, err)
	require.Len(t, ifaces, 1)
	require.Equal(t, "lo", ifaces[0].Name)
	t.Setenv("HTTPS_PROXY", "http://"+outside+":443")

	a := testAttempt(biz.Webhook, biz.Send)
	m := a.m
	m.Credential = biz.Credential{SigningKey: m.Credential.SigningKey}
	m.Payload, err = m.Config.Project([]byte(`{"temperature":21.7,"secret":"never-export"}`), biz.Content{
		MessageID: m.ActionID, TargetID: m.TargetID, TargetRevision: m.Revision, EventTime: m.EventTime,
	})
	require.NoError(t, err)
	m.Digest = sha256.Sum256(m.Payload)
	m.Size = int32(len(m.Payload))
	cert := vectorCert(t)
	reg := prometheus.NewRegistry()
	metrics, err := egress.NewMetrics(reg)
	require.NoError(t, err)
	v := closedDelivery{a: a, resolver: &vectorDNS{}, meter: reg}
	v.adapter = Adapter{Clock: a.clock, External: a.allowed, Resolver: v.resolver, Metrics: metrics}
	v.good = vectorServer(t, inside, cert, a)
	v.bad = vectorServer(t, outside, cert, a)

	// 两端同样可达、同样受信，先给对照端一次正向授权，再要求撤销后连 TCP 也不能收到。
	require.Equal(t, biz.Confirmed, v.send(t, outside, outside).Kind)
	require.Equal(t, int64(1), v.bad.connections.Load())
	v.exerciseDelivery(t)
	v.exercisePolicy(t)
	require.Zero(t, v.good.malformed.Load())
	require.Equal(t, int64(1), v.good.receipts.Load())
	require.Equal(t, int64(1), v.bad.connections.Load())
	require.Equal(t, int64(1), v.bad.requests.Load())
	t.Logf("已确认唯一业务键 %d，策略拒绝 %.0f 次，撤销对照端许可后新增连接 %d",
		v.good.receipts.Load(), v.blocked(t), v.bad.connections.Load()-1)
	v.allProtocols(t, cert)
	t.Logf("13 种协议及地址检查累计策略拒绝 %.0f 次", v.blocked(t))
}
