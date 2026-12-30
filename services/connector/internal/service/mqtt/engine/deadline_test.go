package engine

import (
	"bytes"
	"log/slog"
	"net"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type deadlines struct {
	net.Conn
	read, write time.Time
}

func (d *deadlines) SetReadDeadline(t time.Time) error {
	d.read = t
	return nil
}

func (d *deadlines) SetWriteDeadline(t time.Time) error {
	d.write = t
	return nil
}

type connackFailure struct {
	net.Conn
	request, response bytes.Buffer
}

func (c *connackFailure) Read(b []byte) (int, error) { return c.request.Read(b) }

func (c *connackFailure) Write(b []byte) (int, error) { return c.response.Write(b) }

func (c *connackFailure) SetWriteDeadline(t time.Time) error {
	if c.response.Len() > 0 {
		return net.ErrClosed
	}
	return c.Conn.SetWriteDeadline(t)
}

func TestConnackDeadlineFailureStopsSession(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	defer b.Close()
	socket := &connackFailure{Conn: a}
	first := connectPacket()
	first.ProtocolVersion = 5
	first.Connect.WillFlag, first.Connect.WillTopic = true, willTopic
	require.NoError(t, first.ConnectEncode(&socket.request))
	h := &harness{connected: make(chan struct{})}
	clk := clock.Real()
	logger := telemetry.NewLogger(slog.New(slog.DiscardHandler), clk)
	e, err := New(conf.DefaultConfig().MQTT, 64, h, clk, logger, telemetry.New(prometheus.NewRegistry()))
	require.NoError(t, err)
	require.NoError(t, e.Start())
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	err = e.ServeConnection(t.Context(), socket, "tcp", nil, time.Now())
	require.GreaterOrEqual(t, socket.response.Len(), 4)
	require.Equal(t, byte(packets.Connack), socket.response.Bytes()[0]>>4)
	require.Zero(t, socket.response.Bytes()[3])
	select {
	case <-h.connected:
	default:
		t.Fatal("已写出成功 CONNACK 却没有上线事件")
	}
	require.Equal(t, biz.ConnectionLost, h.reason)
	require.True(t, h.withWill)
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestConnackReleasesHandshakeWriteDeadline(t *testing.T) {
	t.Parallel()
	socket := &deadlines{write: time.Unix(123, 0)}
	e := &Engine{metrics: telemetry.New(prometheus.NewRegistry())}
	h := &harness{connected: make(chan struct{})}
	p := &peer{Conn: socket, engine: e, link: h, deadline: socket.write}
	client := &mqtt.Client{Net: mqtt.ClientConnection{Conn: p}}
	e.OnSessionEstablished(client, packets.Packet{})
	require.True(t, p.online.Load())
	require.Zero(t, socket.write, "WebSocket 控制帧不得沿用 CONNECT 时限")
}

func TestPeerIndependentDeadlines(t *testing.T) {
	t.Parallel()
	socket := &deadlines{}
	end := time.Unix(123, 0)
	p := &peer{Conn: socket, deadline: end}
	require.NoError(t, p.SetReadDeadline(end.Add(time.Second)))
	require.NoError(t, p.SetWriteDeadline(time.Time{}))
	require.Equal(t, end, socket.read)
	require.Equal(t, end, socket.write)
	short := end.Add(-time.Second)
	require.NoError(t, p.SetWriteDeadline(short))
	require.Equal(t, short, socket.write)
	p.online.Store(true)
	require.NoError(t, p.SetReadDeadline(end.Add(time.Minute)))
	require.Equal(t, end.Add(time.Minute), socket.read)
	require.Equal(t, short, socket.write)
	require.NoError(t, p.SetWriteDeadline(time.Time{}))
	require.Zero(t, socket.write)
}
