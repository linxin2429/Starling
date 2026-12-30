package listener

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func wsDial(t *testing.T, s *Server, transport string, settings *tls.Config, origin string) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{TLSClientConfig: settings, HandshakeTimeout: 3 * time.Second, Subprotocols: []string{"mqtt"}}
	headers := http.Header{}
	if origin != "" {
		headers.Add("Origin", origin)
	}
	c, resp, err := dialer.DialContext(t.Context(), transport+"://"+s.Addr(transport)+"/mqtt", headers)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.Equal(t, "mqtt", c.Subprotocol())
	require.NoError(t, c.SetReadDeadline(time.Now().Add(3*time.Second)))
	return c
}

func TestWebSocketByteStream(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	cfg := config()
	cfg.MQTT.WSAddr, cfg.MQTT.WSSAddr = localhost, localhost
	cfg.MQTT.TLS = f.deploy(t)
	cfg.MQTT.WS.AllowedOrigins = []string{"https://console.example"}
	calls := make(chan session, 2)
	s := newServer(cfg, clock.Real(), func(ctx context.Context, in session) error {
		select {
		case calls <- in:
		case <-ctx.Done():
			return ctx.Err()
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(in.conn, buf); err != nil {
			return err
		}
		if _, err := in.conn.Write(buf); err != nil {
			return err
		}
		// 文本消息不应交给 MQTT。等待下一条消息以保持连接到测试端收到数据。
		_, err := in.conn.Read(buf)
		return err
	})
	start(t, s)
	for _, transport := range []string{"ws", "wss"} {
		var settings *tls.Config
		var origin string
		if transport == "wss" {
			settings, origin = f.settings(true), "https://console.example"
		}
		client := wsDial(t, s, transport, settings, origin)
		in := receive(t, calls)
		require.Equal(t, transport, in.transport)
		require.Equal(t, client.LocalAddr().String(), in.conn.RemoteAddr().String())
		if transport == "wss" {
			require.Len(t, in.chain, 2)
		} else {
			require.Empty(t, in.chain)
		}
		for _, packet := range [][]byte{nil, {0xc0}, {0x00, 0xc0, 0x00}} {
			require.NoError(t, client.WriteMessage(websocket.BinaryMessage, packet))
		}
		kind, data, err := client.ReadMessage()
		require.NoError(t, err)
		require.Equal(t, websocket.BinaryMessage, kind)
		require.Equal(t, []byte{0xc0, 0, 0xc0, 0}, data)
		require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte("not MQTT")))
		_, _, err = client.ReadMessage()
		require.Error(t, err)
	}
}

func TestWebSocketRejectsInvalidUpgrade(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.WSAddr = localhost
	cfg.MQTT.WS.AllowedOrigins = []string{"https://console.example"}
	calls := make(chan session, 1)
	s := newServer(cfg, clock.Real(), echo(calls))
	start(t, s)
	for _, tc := range []struct {
		path, protocol string
		origins        []string
		status         int
	}{
		{"/", "mqtt", nil, http.StatusBadRequest},
		{"/mqtt/", "mqtt", nil, http.StatusBadRequest},
		{"/mqtt", "mqttv3.1", nil, http.StatusBadRequest},
		{"/mqtt", "mqtt", []string{"https://other.example"}, http.StatusForbidden},
		{"/mqtt", "mqtt", []string{"https://console.example", "https://other.example"}, http.StatusForbidden},
	} {
		d := websocket.Dialer{HandshakeTimeout: 3 * time.Second, Subprotocols: []string{tc.protocol}}
		_, resp, err := d.DialContext(t.Context(), "ws://"+s.Addr("ws")+tc.path, http.Header{"Origin": tc.origins})
		if resp != nil {
			_ = resp.Body.Close()
		}
		require.Error(t, err)
		require.NotNil(t, resp)
		require.Equal(t, tc.status, resp.StatusCode)
	}
	require.Empty(t, calls)
}

func TestWebSocketMessageBound(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.WSAddr = localhost
	readErr := make(chan error, 1)
	s := newServer(cfg, clock.Real(), func(_ context.Context, in session) error {
		_, err := io.Copy(io.Discard, in.conn)
		readErr <- err
		return err
	})
	start(t, s)
	client := wsDial(t, s, "ws", nil, "")
	// 对端在读到超限长度后即可关闭，写端也可能先得到错误。
	_ = client.WriteMessage(websocket.BinaryMessage, bytes.Repeat([]byte{1}, maxMessageBytes+1))
	select {
	case err := <-readErr:
		require.ErrorIs(t, err, websocket.ErrReadLimit)
	case <-time.After(3 * time.Second):
		t.Fatal("超过 256 KiB 的消息仍在读取")
	}
}

type frameDeadlines struct {
	net.Conn
	write time.Time
}

func (d *frameDeadlines) SetWriteDeadline(t time.Time) error {
	d.write = t
	return nil
}

func TestWebSocketControlWriteDeadline(t *testing.T) {
	t.Parallel()
	socket := &frameDeadlines{}
	c := &wsConn{wsSocket: &wsSocket{Conn: socket}}
	data, pong := time.Unix(10, 0), time.Unix(12, 0)
	require.NoError(t, c.SetWriteDeadline(data))
	require.NoError(t, c.wsSocket.SetWriteDeadline(pong))
	require.Equal(t, data, socket.write)
	require.NoError(t, c.SetWriteDeadline(time.Time{}))
	require.Equal(t, pong, socket.write, "数据写完不能取消正在发送的 Pong 时限")
	require.NoError(t, c.SetWriteDeadline(pong.Add(time.Second)))
	require.Equal(t, pong, socket.write)
	require.NoError(t, c.wsSocket.SetWriteDeadline(time.Time{}))
	require.Equal(t, pong.Add(time.Second), socket.write)
}

func TestWebSocketDeadlinesAndConcurrentWrites(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.WSAddr = localhost
	calls := make(chan session, 1)
	s := newServer(cfg, clock.Real(), func(ctx context.Context, in session) error {
		calls <- in
		<-ctx.Done()
		return ctx.Err()
	})
	start(t, s)
	client := wsDial(t, s, "ws", nil, "")
	conn := receive(t, calls).conn
	require.NoError(t, conn.SetDeadline(time.Time{}))
	_, err := conn.Read(nil)
	require.NoError(t, err)
	out := make(chan error, 2)
	var writes sync.WaitGroup
	defer writes.Wait()
	for _, b := range []byte{1, 2} {
		writes.Go(func() {
			_, err := conn.Write([]byte{b})
			out <- err
		})
	}
	data := make([]byte, 0, 2)
	for range 2 {
		_, chunk, err := client.ReadMessage()
		require.NoError(t, err)
		data = append(data, chunk...)
		require.NoError(t, <-out)
	}
	require.ElementsMatch(t, []byte{1, 2}, data)
	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(-time.Second)))
	_, err = conn.Write([]byte{0xd0, 0})
	var timeout net.Error
	require.ErrorAs(t, err, &timeout)
	require.True(t, timeout.Timeout())
}
