// Package transport 适配 Paho 两个协议客户端。每个 Conn 仅代表一次干净的 MQTT 会话。
package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
)

// Dialer 建立原始 TCP 连接，TLS 与 WebSocket 在它之上协商。
type Dialer func(context.Context, string, string) (net.Conn, error)

// Config 是一次拨号所需的配置。
type Config struct {
	Endpoint                                 string
	Dial                                     Dialer
	TLS                                      *tls.Config
	Legacy                                   bool
	ClientID, Password                       string
	KeepAlive, ConnectTimeout, PubackTimeout time.Duration
	ReceiveMaximum                           uint16
	FilterCount                              int
	WillTopic                                string
	WillPayload                              []byte
	Receive                                  func(topic string, payload []byte)
}

// Limits 是成功 CONNACK 后实际使用的连接参数。
type Limits struct {
	KeepAlive            time.Duration
	PacketSize, Inflight int
}

// Cause 描述一条已建立的连接如何断开。
type Cause struct {
	By   string
	Code byte
	Err  error
}

// Await 等待已写出的 QoS1 PUBLISH 得到确认。否定确认返回相应的码和 nil。
type Await func(context.Context) (byte, error)

// Conn 同步写入以保持顺序，等待 PUBACK 时可并发写入后续消息。
type Conn interface {
	Limits() Limits
	Subscribe(ctx context.Context, filters []string) ([]byte, error)
	Publish(ctx context.Context, name string, payload []byte, qos byte) (Await, error)
	Done() <-chan struct{}
	Cause() Cause
	Abort(err error)
	Close(graceful bool) error
}

// 握手和传输的可判定失败原因。
var (
	ErrPing  = errors.New("device: 心跳超时")
	ErrTLS   = errors.New("device: TLS 证书验证失败")
	ErrFrame = errors.New("device: 非法 MQTT 固定报头或报文过长")
	ErrLost  = errors.New("device: 连接中断")
	ErrAck   = errors.New("device: 等待 PUBACK 超时")
)

// Refused 对应拒绝连接的 CONNACK，隐藏对端返回的自由文本。
type Refused struct{ Code byte }

// Error 返回 MQTT 原因码。
func (e *Refused) Error() string { return fmt.Sprintf("device: 连接被拒绝（0x%02X）", e.Code) }

// Open 建立连接。第二个返回值表示已发送 CONNECT 但未收到 CONNACK，供处理自有连接接管竞态。
func Open(ctx context.Context, c Config) (Conn, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.ConnectTimeout)
	defer cancel()
	raw, err := dial(ctx, c)
	if err != nil {
		return nil, false, networkError(err)
	}
	w := &wire{Conn: raw, legacy: c.Legacy, filters: c.FilterCount}
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	var client Conn
	if c.Legacy {
		client, err = open311(ctx, w, c)
	} else {
		client, err = open5(ctx, w, c)
	}
	stop()
	if err != nil {
		_ = raw.Close()
		if _, ok := errors.AsType[*Refused](err); ok {
			return nil, false, err
		}
		return nil, w.sent.Load(), networkError(err)
	}
	return client, false, nil
}

func networkError(err error) error {
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok ||
		(strings.Contains(err.Error(), "tls:") && strings.Contains(err.Error(), "certificate")) {
		return ErrTLS
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, ErrFrame) {
		return err
	}
	// 对端控制的 CONNACK、HTTP、MQTT 文本以及调用方拨号器的错误都可能包含敏感信息。
	return ErrLost
}

type connection struct {
	raw    *wire
	limits Limits
	cause  atomic.Pointer[Cause]
}

func (c *connection) Limits() Limits { return c.limits }

func (c *connection) Cause() Cause {
	if v := c.cause.Load(); v != nil {
		return *v
	}
	return Cause{By: "network", Err: ErrLost}
}

func (c *connection) Abort(err error) {
	c.cause.CompareAndSwap(nil, &Cause{By: "network", Err: err})
	_ = c.raw.Close()
}

// PacketBytes 精确计算无 MQTT 5 用户属性的 PUBLISH 在网络上的字节数。
func PacketBytes(name string, size int, legacy, qos0 bool) int {
	n := 2 + len(name) + size
	if !qos0 {
		n += 2
	}
	if !legacy {
		n++
	}
	width := 1
	for x := n; x >= 128; x /= 128 {
		width++
	}
	return 1 + width + n
}

// wire 在向解码库暴露剩余长度的最后一个字节之前检查整帧大小。
// Read 的调用方只有 MQTT 客户端读循环，握手成功后才移交读取权。
type wire struct {
	net.Conn
	sent, graceful            atomic.Bool
	legacy                    bool
	filters                   int
	kind                      byte
	header, length, remaining int
}

func (w *wire) Write(p []byte) (int, error) {
	n, err := w.Conn.Write(p)
	if n > 0 && !w.sent.Load() {
		w.sent.Store(true)
	}
	return w.result(n, err)
}

// 旧版 Paho 把所有“本地套接字已关闭”都当成应用已经发过 DISCONNECT，
// 会静默退出读循环而不触发连接丢失回调。拨号器主动复位、超时中止也会产生
// net.ErrClosed，只有 SDK 确实在优雅停机时才允许 Paho 忽略它。
func (w *wire) result(n int, err error) (int, error) {
	if err != nil && w.legacy && !w.graceful.Load() && errors.Is(err, net.ErrClosed) {
		return n, ErrLost
	}
	return n, err
}

func (w *wire) Read(p []byte) (int, error) { return w.result(w.read(p)) }

func (w *wire) read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.remaining > 0 {
		n, err := w.Conn.Read(p[:min(w.remaining, len(p))])
		w.remaining -= n
		return n, err
	}
	n, err := w.Conn.Read(p[:1])
	if n == 0 {
		return n, err
	}
	if w.header == 0 {
		w.kind = p[0] >> 4
		w.header = 1
		return n, err
	}
	w.length |= int(p[0]&127) << (7 * (w.header - 1))
	w.header++
	if w.length+w.header > alink.MaxPayloadBytes || (p[0] >= 128 && w.header == 5) {
		return 0, ErrFrame
	}
	if p[0] < 128 {
		if !w.validLength() {
			return 0, ErrFrame
		}
		w.remaining, w.length, w.header = w.length, 0, 0
	}
	return n, err
}

func (w *wire) validLength() bool {
	// 3.1.1 的 SUBACK 结果在 Paho 中按下标匹配，必须在传入解码器前限制数量。
	if w.legacy && w.kind == 9 {
		return w.length == 2+w.filters
	}
	return w.kind != 0
}
