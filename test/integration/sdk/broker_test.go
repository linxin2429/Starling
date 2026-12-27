//go:build integration

// Package sdk_test 在本机动态端口上启动仓库的 mochi fork，验证设备 SDK 的真实网络交互。
package sdk_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/protocol/devicesign"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

const (
	key      = "a1B2c3D4e5F"
	name     = "dev-0001"
	identity = key + "." + name
	topic    = "/sys/" + key + "/" + name + "/thing/"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type credentials struct {
	server, client *tls.Config
	leaf           tls.Certificate
}

func certificates(t *testing.T) credentials {
	t.Helper()
	now := time.Now()
	makeCert := func(serial int64, cn string) *x509.Certificate {
		return &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: cn}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	ca := makeCert(1, "SDK test root")
	ca.IsCA, ca.BasicConstraintsValid, ca.KeyUsage = true, true, x509.KeyUsageCertSign
	b, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	must(t, err)
	root, err := x509.ParseCertificate(b)
	must(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(root)
	issue := func(cert *x509.Certificate) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		must(t, err)
		der, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, caKey)
		must(t, err)
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}
	server := makeCert(2, "localhost")
	server.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
	server.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	client := makeCert(3, identity)
	client.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	return credentials{
		server: &tls.Config{Certificates: []tls.Certificate{issue(server)}, MinVersion: tls.VersionTLS12, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool},
		client: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}, leaf: issue(client),
	}
}

type hook struct {
	mqtt.HookBase
	secret  string
	version byte
	receive func(*mqtt.Client, packets.Packet) error
}

func (*hook) ID() string { return "device-sdk-test" }
func (*hook) Provides(k byte) bool {
	return k == mqtt.OnConnectAuthenticate || k == mqtt.OnACLCheck || k == mqtt.OnPublish
}

func (h *hook) OnConnectAuthenticate(c *mqtt.Client, p packets.Packet) bool {
	if c.ID != identity || string(p.Connect.Username) != identity || p.ProtocolVersion != h.version || !p.Connect.Clean {
		return false
	}
	if h.secret != "" {
		pass, err := devicesign.Parse(string(p.Connect.Password))
		return err == nil && devicesign.Verify(pass, c.ID, c.ID, []byte(h.secret))
	}
	conn, ok := c.Net.Conn.(interface{ ConnectionState() tls.ConnectionState })
	if !ok || len(p.Connect.Password) != 0 {
		return false
	}
	st := conn.ConnectionState()
	return len(st.VerifiedChains) > 0 && st.PeerCertificates[0].Subject.CommonName == identity
}

func (*hook) OnACLCheck(_ *mqtt.Client, _ string, _ bool) bool { return true }

func (h *hook) OnPublish(c *mqtt.Client, p packets.Packet) (packets.Packet, error) {
	if c.Net.Inline {
		return p, nil
	}
	if err := h.receive(c, p); err != nil {
		return p, err
	}
	// 业务由平台消费，不将设备自己的上报经 /sys/.../# 再转发回设备。
	return p, packets.CodeSuccessIgnore
}

func startBroker(t *testing.T, scheme string, cfg *tls.Config, h *hook) (*mqtt.Server, string) {
	t.Helper()
	s := mqtt.New(&mqtt.Options{Logger: slog.New(slog.DiscardHandler), InlineClient: true})
	must(t, s.AddHook(h, nil))
	t.Cleanup(func() { must(t, s.Close()) })
	if scheme == "ws" || scheme == "wss" {
		must(t, s.Serve())
		return s, webEndpoint(t, s, cfg)
	}
	l := listeners.NewTCP(listeners.Config{ID: scheme, Address: "127.0.0.1:0", TLSConfig: cfg})
	must(t, s.AddListener(l))
	must(t, s.Serve())
	return s, scheme + "://" + l.Address()
}

// mochi 的内建 WS 监听器不会公布分配到的动态端口。使用临时 HTTP 服务完成握手，之后仍交给 mochi。
func webEndpoint(t *testing.T, s *mqtt.Server, cfg *tls.Config) string {
	t.Helper()
	up := websocket.Upgrader{Subprotocols: []string{"mqtt"}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mqtt" {
			http.NotFound(w, r)
			return
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		if c.Subprotocol() != "mqtt" {
			return
		}
		_ = s.EstablishConnection("sdk-ws", &ws{Conn: c.UnderlyingConn(), socket: c, secure: r.TLS})
	}))
	if cfg != nil {
		server.TLS = cfg
		server.StartTLS()
	} else {
		server.Start()
	}
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http") + "/mqtt"
}

type ws struct {
	net.Conn
	socket *websocket.Conn
	reader io.Reader
	secure *tls.ConnectionState
}

func (w *ws) ConnectionState() tls.ConnectionState {
	if w.secure == nil {
		return tls.ConnectionState{}
	}
	return *w.secure
}

func (w *ws) Read(p []byte) (int, error) {
	for {
		if w.reader == nil {
			kind, r, err := w.socket.NextReader()
			if err != nil {
				return 0, err
			}
			if kind != websocket.BinaryMessage {
				return 0, io.ErrUnexpectedEOF
			}
			w.reader = r
		}
		n, err := w.reader.Read(p)
		if !errors.Is(err, io.EOF) {
			return n, err
		}
		w.reader = nil
		if n > 0 {
			return n, nil
		}
	}
}

func (w *ws) Write(p []byte) (int, error) {
	// 拆成两条二进制消息，确保 SDK 不依赖 WebSocket 帧边界。
	if len(p) > 1 {
		if err := w.socket.WriteMessage(websocket.BinaryMessage, p[:1]); err != nil {
			return 0, err
		}
		if err := w.socket.WriteMessage(websocket.BinaryMessage, p[1:]); err != nil {
			return 1, err
		}
		return len(p), nil
	}
	return len(p), w.socket.WriteMessage(websocket.BinaryMessage, p)
}

func run(ctx context.Context, t *testing.T, cfg device.Config, prepare func(*device.Client)) *device.Client {
	t.Helper()
	c, err := device.New(cfg)
	must(t, err)
	if prepare != nil {
		prepare(c)
	}
	lifetime, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(lifetime) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				t.Error(err)
			}
		case <-time.After(12 * time.Second):
			t.Error("SDK 未退出")
		}
	})
	must(t, c.WaitOnline(ctx))
	return c
}
