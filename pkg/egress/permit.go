package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
)

const strictHeaderLimit = 16 << 10

// ErrNoPermit 表示未提供本次操作需要的拨号或写入许可。
var ErrNoPermit = errors.New("egress: 缺少本次操作的许可")

type permitKey struct{}

type permit struct {
	beforeDial, beforeWrite func() error
}

// WithPermit 绑定本次操作的拨号和首写许可。固定目标模式在每次实际连接前调用 beforeDial，
// HTTPS 在握手后第一次写请求前调用 beforeWrite。非 HTTP 协议应在握手后按写入阶段使用 GuardWrites。
// 两个回调可能在不同的协程调用，必须只读取当前执行槽持有的授权，不能延长有效期。
func WithPermit(ctx context.Context, beforeDial, beforeWrite func() error) context.Context {
	check := func(fn func() error) func() error {
		return func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if fn == nil {
				return ErrNoPermit
			}
			return fn()
		}
	}
	return context.WithValue(ctx, permitKey{}, permit{check(beforeDial), check(beforeWrite)})
}

func permitOf(ctx context.Context) permit {
	p, _ := ctx.Value(permitKey{}).(permit)
	return p
}

func (p permit) dial() error {
	if p.beforeDial == nil {
		return ErrNoPermit
	}
	return p.beforeDial()
}

type guardedConn struct {
	net.Conn
	check  func() error
	denied atomic.Pointer[error]
}

// GuardWrites 在首次非空写入前执行一次许可检查。检查失败时后续写入也被拒绝，不能借重试复活许可，
// 其后的读取失败返回同一拒绝原因。建议包在已完成握手的 TLS 连接外侧，避免将握手数据误计为业务请求。
func GuardWrites(conn net.Conn, check func() error) net.Conn {
	if check == nil {
		check = func() error { return ErrNoPermit }
	}
	c := &guardedConn{Conn: conn}
	c.check = sync.OnceValue(func() error {
		err := check()
		if err != nil {
			c.denied.Store(&err)
		}
		return err
	})
	return c
}

// Read 在写入被拒后以拒绝原因代替读取错误。HTTP 传输层会因写入失败关闭连接，并可能只返回读取一侧的错误，
// 调用方据此会把许可失效误判为目标故障。
func (c *guardedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err != nil {
		if denied := c.denied.Load(); denied != nil {
			return n, *denied
		}
	}
	return n, err
}

func (c *guardedConn) Write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if err := c.check(); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

func prepareStrict(req *http.Request) error {
	if req.Host != "" && req.Host != req.URL.Host {
		return blocked(ReasonHost, "host")
	}
	p := permitOf(req.Context())
	if p.beforeDial == nil || p.beforeWrite == nil {
		return ErrNoPermit
	}
	for name := range req.Header {
		switch strings.ToLower(name) {
		case "host", "idempotency-key", "x-idempotency-key", "proxy-authorization", "baggage", "traceparent",
			"tracestate", "x-iot-principal", "cookie", "forwarded", "x-forwarded-for":
			delete(req.Header, name)
		}
	}
	req.GetBody = nil
	return nil
}

// 一次外部操作只使用一次连接。禁止 HTTP/2 并发复用或失效连接重试，以便把首写钩子绑定到唯一许可。
func (c *Client) restrictTransport(tr *http.Transport) {
	if tr.MaxResponseHeaderBytes == 0 {
		tr.MaxResponseHeaderBytes = strictHeaderLimit
	}
	tr.ForceAttemptHTTP2 = false
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetHTTP1(true)
	tr.DisableKeepAlives = true
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
		defer cancel()
		raw, err := c.dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		handshake, cancelHandshake := context.WithTimeout(ctx, c.cfg.TLSHandshakeTimeout)
		defer cancelHandshake()
		return secureHTTP(handshake, raw, addr, tr.TLSClientConfig)
	}
}

func secureHTTP(ctx context.Context, raw net.Conn, addr string, template *tls.Config) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("egress: TLS 主机非法: %w", err)
	}
	cfg := template.Clone()
	cfg.ServerName = host
	conn := tls.Client(raw, cfg)
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("egress: TLS 握手: %w", err)
	}
	return GuardWrites(conn, permitOf(ctx).beforeWrite), nil
}
