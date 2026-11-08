package gb28181

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
)

// 信令传输协议（SIP Via 中的大写形式）。
const (
	SignalUDP = "UDP"
	SignalTCP = "TCP"
)

// listenRetries 是为 UDP 与 TCP 申请同一端口的重试次数。
const listenRetries = 10

// listenerReadyTimeout 是等待监听套接字登记到 sipgo 连接池的上限。
const listenerReadyTimeout = 2 * time.Second

// endpoint 封装一个 sipgo UA 的监听与收发：UDP、TCP 监听同一端口；
// UDP 请求从监听套接字发出（源端口即信令端口，便于对端按源地址回送），
// TCP 请求优先复用已建立的连接（对端在 NAT 后时只能这样回送）。
type endpoint struct {
	ua        *sipgo.UserAgent
	srv       *sipgo.Server
	udpClient *sipgo.Client
	tcpClient *sipgo.Client
	udpConn   net.PacketConn
	tcpLn     net.Listener
	host      string
	port      int
	log       *slog.Logger
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// newEndpoint 创建 UA 并在 host:port 上监听 UDP 与 TCP；port 为 0 时随机选择一个两种协议都可用的端口。
func newEndpoint(ctx context.Context, name, host string, port int, logger *slog.Logger) (*endpoint, error) {
	udpConn, tcpLn, err := listenBoth(ctx, host, port)
	if err != nil {
		return nil, err
	}
	ep := &endpoint{udpConn: udpConn, tcpLn: tcpLn, host: host, log: logger}
	ep.port = udpPort(udpConn)
	if err := ep.init(name); err != nil {
		return nil, errors.Join(err, udpConn.Close(), tcpLn.Close())
	}
	return ep, nil
}

func (e *endpoint) init(name string) error {
	ua, err := sipgo.NewUA(sipgo.WithUserAgent(name), sipgo.WithUserAgentHostname(e.host))
	if err != nil {
		return fmt.Errorf("gb28181: new sip ua: %w", err)
	}
	e.ua = ua
	if e.srv, err = sipgo.NewServer(ua, sipgo.WithServerLogger(e.log)); err != nil {
		return errors.Join(fmt.Errorf("gb28181: new sip server: %w", err), ua.Close())
	}
	addr := net.JoinHostPort(e.host, strconv.Itoa(e.port))
	if e.udpClient, err = sipgo.NewClient(ua, sipgo.WithClientLogger(e.log), sipgo.WithClientConnectionAddr(addr),
		sipgo.WithClientHostname(e.host), sipgo.WithClientPort(e.port)); err != nil {
		return errors.Join(fmt.Errorf("gb28181: new udp client: %w", err), ua.Close())
	}
	e.tcpClient, err = sipgo.NewClient(ua, sipgo.WithClientLogger(e.log), sipgo.WithClientHostname(e.host))
	if err != nil {
		return errors.Join(fmt.Errorf("gb28181: new tcp client: %w", err), ua.Close())
	}
	// ACK 没有响应；注册空处理器，避免 sipgo 对未处理的 ACK 回 405。
	e.srv.OnAck(func(*sip.Request, sip.ServerTransaction) {})
	return nil
}

// serve 启动收包协程，并等待 UDP 监听套接字登记到 sipgo 连接池。
//
// sipgo 在 ServeUDP 协程内部才把监听套接字放入连接池（ListenAndServe 的就绪通知也早于这一步），
// 若此前就以监听地址为源发送请求，sipgo 会尝试重新绑定同一端口并失败。这里轮询连接池直到登记完成。
// 协程在 close 关闭监听后退出。
func (e *endpoint) serve(ctx context.Context) error {
	e.wg.Go(func() {
		if err := e.srv.ServeUDP(e.udpConn); err != nil && !errors.Is(err, net.ErrClosed) {
			e.log.Error("sip udp serve stopped", slog.Any("error", err))
		}
	})
	e.wg.Go(func() {
		// sipgo 的 ServeTCP 在监听关闭后总是返回错误，这里只区分是否为正常关闭。
		if err := e.srv.ServeTCP(e.tcpLn); !errors.Is(err, net.ErrClosed) {
			e.log.Error("sip tcp serve stopped", slog.Any("error", err))
		}
	})
	ctx, cancel := context.WithTimeout(ctx, listenerReadyTimeout)
	defer cancel()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := e.ua.TransportLayer().GetConnection("udp", e.udpConn.LocalAddr().String()); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(fmt.Errorf("gb28181: wait sip listener: %w", ctx.Err()), e.close())
		case <-ticker.C:
		}
	}
}

// close 关闭监听与 UA，并等待收包协程退出。
func (e *endpoint) close() error {
	var err error
	e.closeOnce.Do(func() {
		err = errors.Join(e.ua.Close(), ignoreClosed(e.udpConn.Close()), ignoreClosed(e.tcpLn.Close()))
		e.wg.Wait()
	})
	return err
}

// addr 返回信令地址 host:port。
func (e *endpoint) addr() string { return net.JoinHostPort(e.host, strconv.Itoa(e.port)) }

// client 按信令传输协议选择客户端。
func (e *endpoint) client(transport string) *sipgo.Client {
	if strings.EqualFold(transport, SignalTCP) {
		return e.tcpClient
	}
	return e.udpClient
}

// contact 返回本端 Contact 头。
func (e *endpoint) contact(user, transport string) sip.ContactHeader {
	uri := sip.Uri{Scheme: "sip", User: user, Host: e.host, Port: e.port}
	if strings.EqualFold(transport, SignalTCP) {
		uri.UriParams = sip.NewParams()
		uri.UriParams.Add("transport", "tcp")
	}
	return sip.ContactHeader{Address: uri}
}

// dialogUA 返回指定传输协议的对话 UA。RewriteContact 让对话内请求发往对端源地址（兼容 NAT）。
func (e *endpoint) dialogUA(user, transport string) *sipgo.DialogUA {
	return &sipgo.DialogUA{Client: e.client(transport), ContactHDR: e.contact(user, transport), RewriteContact: true}
}

// do 发送非对话请求并等待最终响应。
func (e *endpoint) do(ctx context.Context, req *sip.Request) (*sip.Response, error) {
	res, err := e.client(req.Transport()).Do(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("gb28181: %s request: %w", req.Method, err)
	}
	return res, nil
}

// newRequest 构造一个 GB28181 风格的请求：Request-URI 为 sip:{toUser}@{realm}，实际发往 dest。
func newRequest(method sip.RequestMethod, fromUser, toUser, realm, dest, transport string) *sip.Request {
	req := sip.NewRequest(method, sip.Uri{Scheme: "sip", User: toUser, Host: realm})
	req.SetDestination(dest)
	req.SetTransport(strings.ToUpper(transport))
	from := &sip.FromHeader{Address: sip.Uri{Scheme: "sip", User: fromUser, Host: realm}, Params: sip.NewParams()}
	from.Params.Add("tag", sip.GenerateTagN(16))
	req.AppendHeader(from)
	req.AppendHeader(&sip.ToHeader{Address: sip.Uri{Scheme: "sip", User: toUser, Host: realm}})
	return req
}

// setBody 设置报文体与 Content-Type。
func setBody(msg interface {
	AppendHeader(sip.Header)
	SetBody([]byte)
}, contentType string, body []byte,
) {
	ct := sip.ContentTypeHeader(contentType)
	msg.AppendHeader(&ct)
	msg.SetBody(body)
}

// respond 回复请求；发送失败只记录日志（事务层会负责重传与超时）。
func respond(
	log *slog.Logger, tx sip.ServerTransaction, req *sip.Request, code int, reason string, hdrs ...sip.Header,
) {
	res := sip.NewResponseFromRequest(req, code, reason, nil)
	for _, h := range hdrs {
		res.AppendHeader(h)
	}
	if err := tx.Respond(res); err != nil {
		log.Warn("sip respond failed", slog.Int("code", code), slog.String("method", req.Method.String()),
			slog.Any("error", err))
	}
}

// fromUser 返回 From 头中的用户部分（GB28181 中即发送方编码）。
func fromUser(req *sip.Request) string {
	if from := req.From(); from != nil {
		return from.Address.User
	}
	return ""
}

// callID 返回 Call-ID。
func callID(msg interface{ CallID() *sip.CallIDHeader }) string {
	if id := msg.CallID(); id != nil {
		return id.Value()
	}
	return ""
}

func listenBoth(ctx context.Context, host string, port int) (net.PacketConn, net.Listener, error) {
	lc := net.ListenConfig{}
	var lastErr error
	for range listenRetries {
		udpConn, err := lc.ListenPacket(ctx, "udp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			return nil, nil, fmt.Errorf("gb28181: listen udp: %w", err)
		}
		actual := udpPort(udpConn)
		tcpLn, err := lc.Listen(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(actual)))
		if err == nil {
			return udpConn, tcpLn, nil
		}
		lastErr = errors.Join(err, udpConn.Close())
		if port != 0 {
			break
		}
	}
	return nil, nil, fmt.Errorf("gb28181: listen tcp: %w", lastErr)
}

// udpPort 返回 UDP 套接字的本地端口。
func udpPort(c net.PacketConn) int {
	if a, ok := c.LocalAddr().(*net.UDPAddr); ok {
		return a.Port
	}
	return 0
}

func ignoreClosed(err error) error {
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// gbDateFormat 是 GB28181 注册成功响应中 Date 头的格式（用于设备校时，不带时区）。
const gbDateFormat = "2006-01-02T15:04:05.000"

// dateHeader 返回 GB28181 校时用的 Date 头。
func dateHeader(now time.Time) sip.Header {
	return sip.NewHeader("Date", now.Format(gbDateFormat))
}
