package lwm2m

import (
	"context"
	"errors"
	"net"

	piondtls "github.com/pion/dtls/v3"
	coapNet "github.com/plgd-dev/go-coap/v3/net"
)

// handshakeListener 包装 go-coap 的 DTLS 监听，把 Accept 得到的 pion 连接包装为 handshakeConn。
//
// go-coap 的 dtls 服务端在收到新连接后调用其 HandshakeContext（结构化接口断言），握手结果由包装层直接拿到，
// 不依赖 go-coap 在 Errors 回调里拼接的错误文案。
type handshakeListener struct {
	*coapNet.DTLSListener
	// onFailure 在握手失败（不含服务端停止导致的取消）时同步调用，不能阻塞。
	onFailure func(remote net.Addr, err error)
}

// AcceptWithContext 实现 go-coap dtls/server.Listener。
func (l *handshakeListener) AcceptWithContext(ctx context.Context) (net.Conn, error) {
	c, err := l.DTLSListener.AcceptWithContext(ctx)
	if err != nil {
		return nil, err
	}
	pc, ok := c.(*piondtls.Conn)
	if !ok {
		return c, nil
	}
	return &handshakeConn{Conn: pc, onFailure: l.onFailure}, nil
}

// handshakeConn 在 pion 连接上拦截 HandshakeContext 以统计握手失败；其余方法（含 ConnectionState）
// 由内嵌的 *piondtls.Conn 提供。
type handshakeConn struct {
	*piondtls.Conn
	onFailure func(remote net.Addr, err error)
}

// HandshakeContext 完成服务端握手。失败时（PSK 身份未知、密钥不匹配导致超时等）回调 onFailure；
// 服务端停止时 go-coap 取消握手上下文，此类取消不计为失败。
func (c *handshakeConn) HandshakeContext(ctx context.Context) error {
	err := c.Conn.HandshakeContext(ctx)
	if err != nil && !errors.Is(err, context.Canceled) {
		c.onFailure(c.RemoteAddr(), err)
	}
	return err
}

// connectionStater 是能返回 DTLS 连接状态的连接（*piondtls.Conn 与 handshakeConn）。
type connectionStater interface {
	ConnectionState() (piondtls.State, bool)
}
