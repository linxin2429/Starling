package send

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

const maxFrame = 1 << 20

var (
	errFrame = errors.New("转发协议响应无效或超限")
	errAuth  = errors.New("目标拒绝授权")
)

type session struct {
	// 限制整个控制会话读取量，远小于进行任意消息订阅所需的缓冲。
	r *bufio.Reader
	w io.Writer
}

func newSession(conn io.ReadWriter) *session {
	return &session{r: bufio.NewReaderSize(io.LimitReader(conn, maxFrame), 16<<10), w: conn}
}

func (s *session) write(b []byte) error {
	if len(b) == 0 || len(b) > maxFrame {
		return errFrame
	}
	n, err := s.w.Write(b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	return nil
}

func (s *session) line() ([]byte, error) {
	b, err := s.r.ReadSlice('\n')
	if err != nil {
		return nil, err
	}
	if len(b) < 2 || b[len(b)-2] != '\r' {
		return nil, errFrame
	}
	return b[:len(b)-2], nil
}

func (s *session) read(n int) ([]byte, error) {
	if n < 0 || n > maxFrame {
		return nil, errFrame
	}
	b := make([]byte, n)
	_, err := io.ReadFull(s.r, b)
	return b, err
}

func (a *attempt) stream(ctx context.Context) biz.Outcome {
	conn, err := a.secure(ctx, a.m.Config.Host)
	if err != nil {
		return a.failure(err)
	}
	defer func() { _ = conn.Close() }()
	o, err := a.exchange(ctx, newSession(conn))
	if errors.Is(err, errAuth) {
		return outcome(biz.PolicyBlocked, "AUTHENTICATION")
	}
	if err != nil {
		return a.failure(err)
	}
	return o
}

func (a *attempt) exchange(ctx context.Context, s *session) (biz.Outcome, error) {
	switch a.m.Config.Protocol {
	case biz.NATS:
		return a.jetstream(ctx, s)
	case biz.Redis:
		return a.redis(ctx, s)
	case biz.MQTT:
		return a.mqtt(ctx, s)
	case biz.Rabbit:
		return a.rabbit(ctx, s)
	default:
		return biz.Outcome{}, biz.ErrEndpoint
	}
}

func (a *attempt) raw(ctx context.Context, host string) (net.Conn, error) {
	if err := a.check(ctx); err != nil {
		return nil, err
	}
	target := net.JoinHostPort(host, strconv.Itoa(a.m.Config.Port))
	conn, err := a.client.Dialer().DialContext(ctx, "tcp", target)
	if err != nil {
		return nil, err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = a.clock.Now().Add(a.m.Config.RequestTimeout)
	}
	if err := conn.SetDeadline(deadline); err != nil {
		_ = conn.Close()
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	a.pass(tcp)
	return &ownedConn{Conn: conn, stop: stop}, nil
}

type ownedConn struct {
	net.Conn
	stop func() bool
}

func (c *ownedConn) Close() error {
	c.stop()
	return c.Conn.Close()
}

func (a *attempt) tlsConfig(host string) (*tls.Config, error) {
	cfg := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	if a.m.Credential.Scheme == "certificate" {
		cert, err := tls.X509KeyPair(a.m.Credential.Chain, a.m.Credential.Secret)
		if err != nil {
			return nil, egress.ErrBlocked
		}
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if !a.clock.Now().Before(a.m.PermitUntil) {
				return nil, egress.ErrNoPermit
			}
			return &cert, nil
		}
	}
	return cfg, nil
}

func (a *attempt) secure(ctx context.Context, host string) (net.Conn, error) {
	cfg, err := a.tlsConfig(host)
	if err != nil {
		return nil, err
	}
	raw, err := a.raw(ctx, host)
	if err != nil {
		return nil, err
	}
	conn := tls.Client(raw, cfg)
	handshake, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := conn.HandshakeContext(handshake); err != nil {
		_ = raw.Close()
		return nil, err
	}
	a.pass(tlsHandshake)
	return egress.GuardWrites(conn, func() error { return a.check(ctx) }), nil
}
