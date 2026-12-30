package listener

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	maxUpgradeBytes = 16 << 10
	maxMessageBytes = 256 << 10
)

func (s *Server) upgrade(conn net.Conn, deadline time.Time) (net.Conn, error) {
	// 每个连接仅允许一次升级，限制握手头占用，沿用 TCP 建立时设置的总时限。
	reader := bufio.NewReaderSize(io.LimitReader(conn, maxUpgradeBytes), 1024)
	req, err := http.ReadRequest(reader)
	if err != nil {
		return nil, fmt.Errorf("mqtt: 读取 WebSocket 请求: %w", err)
	}
	defer req.Body.Close()
	socket := &wsSocket{Conn: conn, limit: deadline}
	w := &upgradeWriter{socket: socket, reader: reader, header: make(http.Header)}
	if req.RequestURI != "/mqtt" || req.Host == "" || req.Body != http.NoBody || !req.ProtoAtLeast(1, 1) {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return nil, errors.New("mqtt: WebSocket 升级路径或请求格式非法")
	}
	if !slices.Contains(websocket.Subprotocols(req), "mqtt") {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return nil, errors.New("mqtt: WebSocket 缺少 mqtt 子协议")
	}
	upgrader := websocket.Upgrader{
		Subprotocols: []string{"mqtt"},
		// 使用独立读缓冲，握手的限长 Reader 不能成为后续 MQTT 数据流的总长度上限。
		ReadBufferSize: 1024, WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			origins := r.Header.Values("Origin")
			return len(origins) == 0 || len(origins) == 1 && slices.Contains(s.cfg.WS.AllowedOrigins, origins[0])
		},
	}
	ws, err := upgrader.Upgrade(w, req, nil)
	if err != nil {
		return nil, fmt.Errorf("mqtt: WebSocket 升级: %w", err)
	}
	ws.SetReadLimit(maxMessageBytes)
	return &wsConn{wsSocket: socket, ws: ws}, nil
}

// 升级器使用标准 HTTP 解析结果，并通过 Hijack 接管已经过 PROXY、TLS 检查的连接。
// HTTP 写路径仅用于升级失败的响应，成功时握手和后续报文由 gorilla 写出。
type upgradeWriter struct {
	socket net.Conn
	reader *bufio.Reader
	header http.Header
	err    error
}

func (w *upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	rw := bufio.NewReadWriter(w.reader, bufio.NewWriterSize(w.socket, 512))
	return w.socket, rw, nil
}

func (w *upgradeWriter) Header() http.Header { return w.header }

func (w *upgradeWriter) WriteHeader(code int) {
	w.header.Set("Connection", "close")
	out := bufio.NewWriterSize(w.socket, 512)
	_, _ = fmt.Fprintf(out, "HTTP/1.1 %d %s\r\n", code, http.StatusText(code))
	_ = w.header.Write(out)
	_, _ = out.WriteString("\r\n")
	w.err = out.Flush()
}

func (w *upgradeWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	return w.socket.Write(p)
}

// gorilla 在升级时清空时限，写每个数据帧和控制帧前也会重设写时限。
// 这里把协议库的时限限制在引擎指定的范围内，即使并发断开也不能延长写时限。
type wsSocket struct {
	net.Conn
	mu         sync.Mutex
	limit      time.Time
	frameLimit time.Time
}

func (s *wsSocket) clamp(t time.Time) time.Time {
	if !s.limit.IsZero() && (t.IsZero() || s.limit.Before(t)) {
		return s.limit
	}
	return t
}

// SetDeadline 保留升级过程的总时限。
func (s *wsSocket) SetDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Conn.SetDeadline(s.clamp(t))
}

// SetWriteDeadline 限制 WebSocket 库内部指定的写时限。
func (s *wsSocket) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frameLimit = t
	return s.Conn.SetWriteDeadline(s.clamp(t))
}

type wsConn struct {
	*wsSocket
	ws          *websocket.Conn
	read, write sync.Mutex
	message     io.Reader
}

// SetDeadline 由 MQTT 引擎在握手前设置。上线后单独续读时限。
func (c *wsConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit = t
	return c.Conn.SetDeadline(t)
}

// SetWriteDeadline 可在写阻塞时由断开流程调用，不依赖写锁。
func (c *wsConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit = t
	// 数据帧写完时，读协程可能已开始回复 Ping，保留控制帧自己的写时限。
	return c.Conn.SetWriteDeadline(c.clamp(c.frameLimit))
}

// Read 将二进制消息串为字节流。一个 MQTT 包可以跨消息，单个消息也可包含多个包。
func (c *wsConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.read.Lock()
	defer c.read.Unlock()
	for {
		if c.message == nil {
			kind, r, err := c.ws.NextReader()
			if err != nil {
				return 0, fmt.Errorf("mqtt: 读取 WebSocket 帧: %w", err)
			}
			if kind != websocket.BinaryMessage {
				return 0, errors.New("mqtt: 仅接受 WebSocket 二进制帧")
			}
			c.message = r
		}
		n, err := c.message.Read(p)
		if !errors.Is(err, io.EOF) {
			return n, err
		}
		c.message = nil
		if n > 0 {
			return n, nil
		}
	}
}

// Write 以二进制帧发送 MQTT 字节流。
func (c *wsConn) Write(p []byte) (int, error) {
	c.write.Lock()
	defer c.write.Unlock()
	n := 0
	for len(p) > 0 {
		size := min(len(p), maxMessageBytes)
		if err := c.ws.WriteMessage(websocket.BinaryMessage, p[:size]); err != nil {
			return n, fmt.Errorf("mqtt: 写 WebSocket 帧: %w", err)
		}
		n += size
		p = p[size:]
	}
	return n, nil
}
