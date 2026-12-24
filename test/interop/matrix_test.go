//go:build integration

package interop

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

type broker struct {
	mqtt.HookBase
	password  string
	completed atomic.Int32
	received  atomic.Uint32
}

func (*broker) ID() string { return "interop" }

func (*broker) Provides(h byte) bool {
	return h == mqtt.OnConnectAuthenticate || h == mqtt.OnACLCheck || h == mqtt.OnPublish || h == mqtt.OnQosComplete
}

func (b *broker) OnConnectAuthenticate(c *mqtt.Client, p packets.Packet) bool {
	version := byte(4)
	if strings.Contains(c.ID, "go5") {
		version = 5
	}
	return c.ID == string(p.Connect.Username) && p.ProtocolVersion == version && b.password == string(p.Connect.Password)
}

func (*broker) OnACLCheck(_ *mqtt.Client, _ string, _ bool) bool { return true }

func (b *broker) OnPublish(c *mqtt.Client, p packets.Packet) (packets.Packet, error) {
	if c.Net.Inline {
		return p, nil
	}
	if string(p.Payload) == response && p.TopicName == "/"+c.ID+"/user/telemetry" {
		b.received.Or(1 << p.FixedHeader.Qos)
	}
	return p, packets.CodeSuccessIgnore
}

func (b *broker) OnQosComplete(_ *mqtt.Client, p packets.Packet) {
	if !p.InboundPublish && p.FixedHeader.Type == packets.Puback {
		b.completed.Add(1)
	}
}

func newBroker(t *testing.T) (*mqtt.Server, *broker) {
	t.Helper()
	b := &broker{password: rand.Text()}
	s := mqtt.New(&mqtt.Options{Logger: slog.New(slog.DiscardHandler), InlineClient: true})
	require.NoError(t, s.AddHook(b, nil))
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return s, b
}

func TestInterop(t *testing.T) {
	s, b := newBroker(t)
	ws := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mqtt" {
			http.NotFound(w, r)
			return
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"mqtt"}})
		if err != nil {
			return
		}
		defer c.CloseNow()
		_ = s.EstablishConnection("ws", websocket.NetConn(r.Context(), c, websocket.MessageBinary))
	})
	plain, secure := httptest.NewServer(ws), httptest.NewTLSServer(ws)
	t.Cleanup(plain.Close)
	t.Cleanup(secure.Close)
	roots := x509.NewCertPool()
	roots.AddCert(secure.Certificate())
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: secure.TLS.Certificates}
	tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: "127.0.0.1:0"})
	enc := listeners.NewTCP(listeners.Config{ID: "tls", Address: "127.0.0.1:0", TLSConfig: tlsConfig})
	require.NoError(t, s.AddListener(tcp))
	require.NoError(t, s.AddListener(enc))
	require.NoError(t, s.Serve())
	ep := Endpoints{
		TCP: tcp.Address(), TLS: enc.Address(), WS: plain.Listener.Addr().String(), WSS: secure.Listener.Addr().String(),
		Trust: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
	}
	Run(t, ep, func(_ *testing.T, name string) Device {
		b.completed.Store(0)
		b.received.Store(0)
		topic := "/" + name + "/user/telemetry"
		return Device{ID: name, Password: b.password, Topic: topic, Send: func(t *testing.T, payload []byte) func(*testing.T, bool) {
			require.NoError(t, s.Publish(topic, payload, false, 1))
			return func(t *testing.T, acked bool) {
				require.Eventually(t, func() bool { return b.received.Load() == 7 }, time.Second, time.Millisecond)
				if acked {
					require.Eventually(t, func() bool { return b.completed.Load() == 1 }, time.Second, time.Millisecond)
				} else {
					require.Zero(t, b.completed.Load())
				}
			}
		}}
	})
}

// splitPublish 让下行正文跨过旧的 MQTTYield 轮询边界，稳定复现半包读超时。
type splitPublish struct {
	net.Conn
	split *atomic.Bool
}

func (c splitPublish) Write(p []byte) (int, error) {
	if len(p) <= 2 || p[0]>>4 != publish {
		return c.Conn.Write(p)
	}
	n, err := c.Conn.Write(p[:2])
	if err != nil {
		return n, err
	}
	<-time.After(300 * time.Millisecond)
	c.split.Store(true)
	m, err := c.Conn.Write(p[n:])
	return n + m, err
}

func TestEmbeddedDelayedPublish(t *testing.T) {
	binary := compileEmbedded(t)
	s, b := newBroker(t)
	require.NoError(t, s.Serve())
	ctx, cancel := context.WithTimeout(t.Context(), packetTimeout)
	defer cancel()
	listen, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var worker errgroup.Group
	var split atomic.Bool
	worker.Go(func() error {
		conn, err := listen.Accept()
		if err != nil {
			return err
		}
		defer conn.Close()
		return s.EstablishConnection("tcp", splitPublish{Conn: conn, split: &split})
	})
	t.Cleanup(func() {
		_ = listen.Close()
		require.NoError(t, worker.Wait())
	})
	d := Device{ID: "late-c311", Password: b.password, Topic: "/late-c311/user/telemetry"}
	c := connectEmbedded(ctx, t, binary, listen.Addr().String(), d)
	require.NoError(t, s.Publish(d.Topic, []byte(request), false, 1))
	c.receive()
	require.True(t, split.Load())
	require.Eventually(t, func() bool { return b.completed.Load() == 1 }, time.Second, time.Millisecond)
	c.disconnect()
}

func FuzzReadPacket(f *testing.F) {
	for _, seed := range [][]byte{{0x40, 2, 0, 1}, {0x32, 5, 0, 1, 'x', 0, 7}, {0x40, 3, 0, 1, 0x83}, {0x32, 2, 0, 3}, {0x10, 0x80}} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input []byte) {
		p, err := readPacket(bufio.NewReader(bytes.NewReader(input)))
		if err == nil && (p.kind == puback || p.kind == publish && p.qos > 0) {
			require.Len(t, p.id, 2)
		}
	})
}
