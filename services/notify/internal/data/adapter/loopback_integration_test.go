//go:build integration

package adapter

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// loopback 只在集成测试里替换真实 TCP 地址。解析器、显式端口和证书都来自当前进程。
// 生产策略拒绝所有回环地址，其 DNS 与首写许可的否定路径由 pkg/egress 独立覆盖。
type loopback struct {
	outbound
	address string
	port    int
}

func (*loopback) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
}

func newLoopback(t *testing.T, addr net.Addr) *loopback {
	t.Helper()
	tcp, ok := addr.(*net.TCPAddr)
	require.True(t, ok)
	require.True(t, tcp.IP.IsLoopback())
	l := &loopback{address: tcp.String(), port: tcp.Port}
	l.clk, l.tlsTimeout = clock.NewFake(sampleTime()), 2*time.Second
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Policy = egress.PolicyConfig{AllowCIDRs: []string{"127.0.0.1"}, AllowedPorts: []int{l.port}}
	var err error
	l.client, err = egress.NewClient(cfg, egress.WithClock(l.clk), egress.WithResolver(l))
	require.NoError(t, err)
	l.webhookClient = l.client
	t.Cleanup(l.client.CloseIdleConnections)
	return l
}

func (l *loopback) send(ctx context.Context, op *attempt, r egress.Request) (*egress.Response, error) {
	u, err := url.Parse(r.URL)
	if err != nil || u.Scheme != "https" || u.Host != op.Host {
		return nil, egress.ErrBlocked
	}
	u.Host = l.address
	r.URL = u.String()
	if err := op.begin(); err != nil {
		return nil, err
	}
	return l.outbound.send(ctx, op, r)
}

func (l *loopback) open(ctx context.Context, op *attempt) (net.Conn, error) {
	op.Port = l.port
	return l.outbound.open(ctx, op)
}

func trustLocalServer(t *testing.T, s *httptest.Server) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "localhost.pem")
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
	require.NoError(t, os.WriteFile(file, cert, 0o600))
	t.Setenv("SSL_CERT_FILE", file)
}

func TestLoopbackTLS(t *testing.T) {
	// 测试 CA 仅用于本进程的模拟服务，不通过配置开关放宽生产 ACL。
	base := httptest.NewTLSServer(http.NotFoundHandler())
	defer base.Close()
	trustLocalServer(t, base)
	for _, channel := range biz.Channels() {
		t.Run(string(channel), func(t *testing.T) {
			if channel == biz.SMTP {
				checkRelay(t, base.TLS.Certificates, biz.Accepted)
				checkRelay(t, base.TLS.Certificates, biz.Unknown)
				return
			}
			checkProvider(t, channel)
		})
	}
}

func checkProvider(t *testing.T, channel biz.Channel) {
	t.Helper()
	m := makeMaterial(channel, biz.Send)
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.TLS == nil || r.Method != http.MethodPost || r.Header.Get("Traceparent") != "" {
			t.Error("模拟协议未走受控 TLS POST")
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, 65537))
		if err != nil || len(raw) > 65536 {
			t.Error("请求体错误")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if channel == biz.Webhook {
			if egress.VerifySignature(r.Header.Get(egress.HeaderSignature), m.Endpoint.SigningKey, raw,
				sampleTime(), egress.DefaultSignatureTolerance) != nil || r.Header.Get(egress.HeaderMessageID) != m.DispatchID {
				t.Error("Webhook 请求签名或绑定不正确")
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}
		body := providerResponse(channel, r, raw)
		if body == "" {
			t.Error("渠道请求未匹配固定协议")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if _, err := io.WriteString(w, body); err != nil {
			t.Error("写出模拟响应失败")
		}
	}))
	defer server.Close()
	w := newLoopback(t, server.Listener.Addr())
	a := adapterFor(t, m, w)
	out := a.Execute(t.Context(), m)
	require.Equal(t, biz.Accepted, out.Result, out.Evidence.Reason)
	require.EqualValues(t, 1, requests.Load())
	require.Equal(t, sampleTime(), out.StartedAt)
}

func providerResponse(channel biz.Channel, r *http.Request, b []byte) string {
	auth := r.Header.Get("Authorization")
	query := r.URL.Query()
	switch channel {
	case biz.AliSMS:
		if strings.HasPrefix(auth, "ACS3-HMAC-SHA256 ") && query.Get("PhoneNumbers") == "13900000000" {
			return `{"Code":"OK","BizId":"receipt-1"}`
		}
	case biz.AliVoice:
		if strings.HasPrefix(auth, "ACS3-HMAC-SHA256 ") && query.Get("PlayTimes") == "1" {
			return `{"Code":"OK","CallId":"receipt-2"}`
		}
	case biz.TencentSMS:
		if strings.HasPrefix(auth, "TC3-HMAC-SHA256 ") && r.Header.Get("X-TC-Action") == "SendSms" {
			return `{"Response":{"SendStatusSet":[{"PhoneNumber":"+8613900000000","Code":"Ok","SerialNo":"item"}]}}`
		}
	case biz.DingTalk:
		if query.Get("sign") != "" && query.Get("timestamp") != "" {
			return `{"errcode":0}`
		}
	case biz.Feishu:
		if strings.Contains(string(b), `"sign":`) && strings.Contains(r.URL.Path, "/hook/") {
			return `{"code":0}`
		}
	case biz.WeCom:
		if query.Get("key") != "" && strings.Contains(string(b), "msgtype") {
			return `{"errcode":0}`
		}
	default:
	}
	return ""
}

func checkRelay(t *testing.T, certificates []tls.Certificate, want biz.Result) {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: certificates, MinVersion: tls.VersionTLS12})
	require.NoError(t, err)
	defer ln.Close()
	m := makeMaterial(biz.SMTP, biz.Send)
	w := newLoopback(t, ln.Addr())
	a := adapterFor(t, m, w)
	done := make(chan error, 1)
	go func() { done <- serveRelay(ln, m, want) }()
	out := a.Execute(t.Context(), m)
	_ = ln.Close()
	require.NoError(t, <-done)
	require.Equal(t, want, out.Result)
}

func serveRelay(ln net.Listener, m biz.Material, want biz.Result) error {
	c, err := ln.Accept()
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.SetDeadline(clock.Real().Now().Add(5 * time.Second)); err != nil {
		return err
	}
	in := textproto.NewReader(bufio.NewReader(c))
	if _, err := io.WriteString(c, "220 test\r\n"); err != nil {
		return err
	}
	for _, dialog := range []struct{ prefix, reply string }{
		{"EHLO ", "250-smtp.example.com\r\n250 AUTH PLAIN\r\n"},
		{"AUTH PLAIN ", "235 OK\r\n"},
		{"MAIL FROM:<sender@example.com>", "250 OK\r\n"},
		{"RCPT TO:<x@example.com>", "250 OK\r\n"},
		{"DATA", "354 Start\r\n"},
	} {
		line, err := in.ReadLine()
		if err != nil || !strings.HasPrefix(line, dialog.prefix) {
			return errors.New("中继命令或顺序不正确")
		}
		if _, err := io.WriteString(c, dialog.reply); err != nil {
			return err
		}
	}
	body, err := in.ReadDotBytes()
	if err != nil || !strings.Contains(string(body), m.AttemptID) {
		return errors.New("中继投递标识不一致")
	}
	if want == biz.Accepted {
		_, err = io.WriteString(c, "250 OK\r\n")
	}
	return err
}
