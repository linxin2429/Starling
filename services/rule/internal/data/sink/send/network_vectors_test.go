//go:build sinkvectors

package send

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 正常 HTTPS 请求用完整适配器验证端到端收件。真实数据库语义另由各产品容器测试覆盖。
func (v *vectorReceiver) acceptProtocol(w http.ResponseWriter, r *http.Request, m *biz.Material, body []byte) {
	op, err := operationFor(m)
	if err != nil || op.method != r.Method || op.path != r.URL.RequestURI() || !bytes.Equal(body, op.body) ||
		r.TLS == nil || r.TLS.ServerName != m.Config.Host || !v.signed(r, m, body) {
		v.malformed.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch m.Config.Protocol {
	case biz.S3:
		w.Header().Set("X-Amz-Checksum-Sha256", encode(m.Digest[:]))
		w.WriteHeader(http.StatusOK)
	case biz.Elastic:
		_, _ = fmt.Fprintf(w, `{"items":[{"create":{"_index":%q,"_id":%q,"status":201}}]}`, m.Config.Index, m.ActionID)
	case biz.TDengine:
		_, _ = io.WriteString(w, `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[1]]}`)
	case biz.ClickHouse:
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (v *vectorReceiver) signed(r *http.Request, m *biz.Material, b []byte) bool {
	for _, k := range []string{"Cookie", "traceparent", "tracestate", "baggage", "X-Forwarded-For", "X-Tenant-Id"} {
		if r.Header.Get(k) != "" {
			return false
		}
	}
	if m.Config.Protocol == biz.S3 {
		return strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") &&
			r.Header.Get("If-None-Match") == "*" && r.Header.Get("X-Amz-Meta-Message-Id") == m.ActionID &&
			r.Header.Get("X-Amz-Checksum-Sha256") == encode(m.Digest[:])
	}
	return r.Header.Get(egress.HeaderMessageID) == m.ActionID &&
		egress.VerifySignature(r.Header.Get(egress.HeaderSignature), m.Credential.SigningKey, b, v.now, 5*time.Minute) == nil
}

type portProbe struct {
	listener    net.Listener
	connections atomic.Int64
	accepted    atomic.Int64
}

func newPortProbe(t *testing.T, ip string, port int, cert tls.Certificate) *portProbe {
	t.Helper()
	var config net.ListenConfig
	l, err := config.Listen(t.Context(), "tcp4", net.JoinHostPort(ip, strconv.Itoa(port)))
	require.NoError(t, err)
	p := &portProbe{listener: l}
	var g errgroup.Group
	g.Go(func() error {
		for {
			c, err := l.Accept()
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			if err != nil {
				return err
			}
			p.connections.Add(1)
			if err := p.receive(c, cert); err != nil {
				return err
			}
		}
	})
	t.Cleanup(func() {
		require.NoError(t, p.listener.Close())
		require.NoError(t, g.Wait())
	})
	return p
}

func (p *portProbe) receive(c net.Conn, cert tls.Certificate) error {
	conn := tls.Server(c, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(clock.Real().Now().Add(3 * time.Second)); err != nil {
		return err
	}
	var challenge [16]byte
	if _, err := io.ReadFull(conn, challenge[:]); err != nil {
		return err
	}
	if conn.ConnectionState().ServerName != "target.example.org" {
		return biz.ErrDenied
	}
	p.accepted.Add(1)
	_, err := conn.Write(challenge[:])
	return err
}

func (v *closedDelivery) protocolSetup(t *testing.T, protocol string, cert tls.Certificate) *attempt {
	t.Helper()
	a := testAttempt(protocol, biz.Send)
	m := a.m
	if !m.Config.SignsRequest() {
		m.Credential.SigningKey = nil
	}
	if protocol == biz.Kafka {
		key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
		require.NoError(t, err)
		defer clear(key)
		m.Credential.Secret = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})
		m.Credential.Chain = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	}
	require.True(t, m.Credential.TransportFor(&m.Config))
	t.Cleanup(m.Clear)
	v.adapter.External = a.allowed
	return a
}

func (v *closedDelivery) selectAddress(m *biz.Material, ip string, answers ...string) {
	d := &m.Config
	v.adapter.Registry = biz.Registry{m.TenantID: {PolicyRevision: m.Policy, Endpoints: []biz.Endpoint{{
		Protocol: d.Protocol, Host: d.Host, Port: d.Port, Verified: true, VerificationID: d.VerificationID,
		Resources: []string{d.Resource()}, CIDRs: []string{ip + "/32"},
		DedupMode: d.DedupMode, DedupRetention: d.DedupRetention,
	}}}}
	v.resolver.answer = nil
	for _, s := range answers {
		v.resolver.answer = append(v.resolver.answer, netip.MustParseAddr(s))
	}
}

// 非 HTTP 使用与协议相同的受控 TLS 拨号做健康对照，只回送测试标识。禁址试验则必须完整调用各驱动。
func (v *closedDelivery) approved(t *testing.T, a *attempt, ip string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	v.selectAddress(a.m, ip, ip)
	if a.m.Config.Port == 443 {
		snapshot := *a.m
		v.good.protocol.Store(&snapshot)
		v.bad.protocol.Store(&snapshot)
		o := v.adapter.Do(ctx, a.m, a.start)
		require.Equal(t, biz.Confirmed, o.Kind, o.Reason)
		return
	}
	client, err := v.adapter.client(a.m)
	require.NoError(t, err)
	defer client.CloseIdleConnections()
	a.client = client
	c, err := a.secure(a.guard(ctx), a.m.Config.Host)
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	challenge := a.m.Digest[:16]
	_, err = c.Write(challenge)
	require.NoError(t, err)
	var echoed [16]byte
	_, err = io.ReadFull(c, echoed[:])
	require.NoError(t, err)
	require.Equal(t, challenge, echoed[:])
}

func (v *closedDelivery) denied(t *testing.T, a *attempt, answers ...string) {
	t.Helper()
	expect := v.blocked(t) + 1
	v.selectAddress(a.m, inside, answers...)
	before := v.resolver.count.Load()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	o := v.adapter.Do(ctx, a.m, func(context.Context) error {
		v.starts.Add(1)
		return biz.ErrDenied
	})
	require.Equal(t, biz.PolicyBlocked, o.Kind, o.Reason)
	require.Equal(t, before+1, v.resolver.count.Load())
	require.InDelta(t, expect, v.blocked(t), 0.01)
}

func (v *closedDelivery) allProtocols(t *testing.T, cert tls.Certificate) {
	t.Helper()
	for _, protocol := range []string{
		biz.Webhook, biz.TDengine, biz.ClickHouse, biz.Elastic, biz.Influx, biz.S3,
		biz.Kafka, biz.Rabbit, biz.MQTT, biz.NATS, biz.Redis, biz.Postgres, biz.MySQL,
	} {
		t.Run(protocol, func(t *testing.T) {
			a := v.protocolSetup(t, protocol, cert)
			cfg := &a.m.Config
			good, bad := &v.good.connections, &v.bad.connections
			if cfg.Port != 443 {
				pos := newPortProbe(t, inside, cfg.Port, cert)
				neg := newPortProbe(t, outside, cfg.Port, cert)
				good, bad = &pos.connections, &neg.connections
				t.Cleanup(func() {
					require.Equal(t, int64(3), pos.accepted.Load())
					require.Equal(t, int64(1), neg.accepted.Load())
				})
			}
			initial := bad.Load()
			starts := v.starts.Load()
			v.approved(t, a, outside)
			require.Equal(t, initial+1, bad.Load())
			for _, purpose := range []string{biz.ProbeOnly, biz.Send, biz.Send} {
				n := good.Load()
				a.m.Purpose = biz.Send
				v.approved(t, a, inside)
				a.m.Purpose = purpose
				v.denied(t, a, outside)
				v.denied(t, a, inside, outside)
				require.Equal(t, n+1, good.Load())
				require.Equal(t, initial+1, bad.Load())
				require.Equal(t, starts, v.starts.Load())
			}
			require.Zero(t, v.good.malformed.Load())
			require.Zero(t, v.bad.malformed.Load())
			t.Logf("修订 %d，允许重连 3 次，单一禁址及混合答案阻断 6 次，禁址新增连接 0", a.m.Policy)
		})
	}
}
