package transport

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// dial 仅访问应用显式配置的接入地址，不读取代理环境变量或跟随 HTTP 重定向。
func dial(ctx context.Context, c Config) (net.Conn, error) {
	u, err := url.Parse(c.Endpoint)
	if err != nil {
		return nil, err
	}
	d := c.Dial
	if d == nil {
		d = (&net.Dialer{}).DialContext
	}
	if u.Scheme == "ws" || u.Scheme == "wss" {
		return dialWebsocket(ctx, d, u, c.TLS)
	}
	port := "1883"
	if u.Scheme == "tls" {
		port = "8883"
	}
	raw, err := d(ctx, "tcp", net.JoinHostPort(u.Hostname(), cmp.Or(u.Port(), port)))
	if err != nil {
		return nil, err
	}
	if u.Scheme == "tcp" {
		return raw, nil
	}
	secure := tls.Client(raw, c.TLS)
	if err := secure.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return secure, nil
}

func dialWebsocket(ctx context.Context, d Dialer, u *url.URL, cfg *tls.Config) (net.Conn, error) {
	u.Path = "/mqtt"
	dialer := websocket.Dialer{
		NetDialContext: d, TLSClientConfig: cfg, Subprotocols: []string{"mqtt"},
	}
	ws, res, err := dialer.DialContext(ctx, u.String(), nil)
	if res != nil && res.Body != nil {
		_ = res.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	if ws.Subprotocol() != "mqtt" {
		_ = ws.Close()
		return nil, errors.New("device: 未协商 MQTT 子协议")
	}
	return &wsStream{Conn: ws.UnderlyingConn(), socket: ws}, nil
}

// wsStream 将连续的 WebSocket 二进制消息视作字节流，允许 MQTT 报文跨帧。
type wsStream struct {
	net.Conn
	socket  *websocket.Conn
	reader  io.Reader
	writeMu sync.Mutex
}

func (w *wsStream) Read(p []byte) (int, error) {
	for {
		if w.reader == nil {
			kind, r, err := w.socket.NextReader()
			if err != nil {
				return 0, err
			}
			if kind != websocket.BinaryMessage {
				return 0, ErrFrame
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

func (w *wsStream) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if err := w.socket.WriteMessage(websocket.BinaryMessage, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *wsStream) SetWriteDeadline(t time.Time) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return w.socket.SetWriteDeadline(t)
}
