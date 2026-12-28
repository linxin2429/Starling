package send

import (
	"context"
	"crypto/tls"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/pkg/egress"
)

// 驱动使用目标原始 FQDN，不接受解析缓存、Unix socket、多地址回退或用于取消请求的二次连接。
func (a *attempt) dbDial(ctx context.Context) func(context.Context, string, string) (net.Conn, error) {
	allowed := net.JoinHostPort(a.m.Config.Host, strconv.Itoa(a.m.Config.Port))
	var used atomic.Bool
	return func(dial context.Context, network, address string) (net.Conn, error) {
		if network != "tcp" || address != allowed || !used.CompareAndSwap(false, true) {
			return nil, egress.ErrBlocked
		}
		if err := dial.Err(); err != nil {
			return nil, err
		}
		c, err := a.raw(ctx, a.m.Config.Host)
		if err != nil {
			return nil, err
		}
		return &dbConn{Conn: c, clock: a.clock.Now, permit: a.m.PermitUntil, left: maxFrame}, nil
	}
}

type dbConn struct {
	net.Conn
	clock  func() time.Time
	permit time.Time
	left   int
}

func (c *dbConn) Read(p []byte) (int, error) {
	if c.left <= 0 {
		return 0, errFrame
	}
	n, err := c.Conn.Read(p[:min(len(p), c.left)])
	c.left -= n
	return n, err
}

func (c *dbConn) Write(p []byte) (int, error) {
	if len(p) > 0 && !c.clock().Before(c.permit) {
		return 0, egress.ErrNoPermit
	}
	return c.Conn.Write(p)
}

func (a *attempt) handshake(ctx context.Context, conn net.Conn) error {
	secured, ok := conn.(*tls.Conn)
	if !ok {
		return egress.ErrBlocked
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := secured.HandshakeContext(ctx); err != nil {
		return err
	}
	a.pass(tlsHandshake)
	return a.check(ctx)
}
