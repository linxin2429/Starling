package transport

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"sync"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session/state"

	"github.com/linxin2429/Starling/protocol/alink"
)

type v5 struct {
	connection
	client  *paho.Client
	session *cleanSession
	stream  *packetStream
	ping    pinger
}

// cleanSession 只属于一条连接。Paho 的断开回调晚于 Done，此处在唤醒等待者前保存对端原因码。
type cleanSession struct {
	*state.State
	owner *v5
}

func (s *cleanSession) ConnectionLost(d *packets.Disconnect) error {
	if d != nil {
		s.owner.cause.Store(&Cause{By: "server", Code: d.ReasonCode})
	}
	return s.State.ConnectionLost(d)
}

// transient 只禁用 Paho 的跨连接持久化。每次 CONNECT 均为 Clean Start、会话过期时间为零，
// 在途编号、配额、确认与 QoS2 去重仍由 state.State 在当前连接管理。唯一重发副本在应用出站队列。
type transient struct{}

func (transient) Put(uint16, byte, io.WriterTo) error { return nil }
func (transient) Get(uint16) (io.ReadCloser, error)   { return nil, io.EOF }
func (transient) Delete(uint16) error                 { return nil }
func (transient) Quarantine(uint16) error             { return nil }
func (transient) List() ([]uint16, error)             { return nil, nil }
func (transient) Reset() error                        { return nil }

func open5(ctx context.Context, w *wire, c Config) (Conn, error) {
	v := &v5{stream: &packetStream{Conn: w, timeout: c.PubackTimeout}}
	v.raw = w
	v.ping.abort = v.Abort
	v.session = &cleanSession{State: state.New(transient{}, transient{}), owner: v}
	receive := c.Receive
	v.client = paho.NewClient(paho.ClientConfig{
		Conn: v.stream, Session: v.session, PingHandler: &v.ping,
		PacketTimeout: max(c.ConnectTimeout, c.PubackTimeout),
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(p paho.PublishReceived) (bool, error) {
			receive(p.Packet.Topic, p.Packet.Payload)
			return true, nil
		}},
	})
	ack, err := v.client.Connect(ctx, connectPacket(c))
	if err != nil {
		_ = v.session.Close()
		if ack != nil && ack.ReasonCode >= 0x80 {
			return nil, &Refused{Code: ack.ReasonCode}
		}
		return nil, err
	}
	v.limits = limits5(ack, c.KeepAlive)
	if ack.SessionPresent || v.limits.Inflight == 0 || v.limits.PacketSize == 0 {
		_ = v.Close(false)
		return nil, ErrFrame
	}
	return v, nil
}

func connectPacket(c Config) *paho.Connect {
	req := &paho.Connect{
		ClientID: c.ClientID, Username: c.ClientID, UsernameFlag: true,
		Password: []byte(c.Password), PasswordFlag: c.Password != "", CleanStart: true,
		KeepAlive: uint16(c.KeepAlive / time.Second), //nolint:gosec // 配置限定在 30～1200 秒。
		Properties: &paho.ConnectProperties{
			ReceiveMaximum: &c.ReceiveMaximum, MaximumPacketSize: new(uint32(alink.MaxPayloadBytes)),
		},
	}
	if c.WillTopic != "" {
		req.WillMessage = &paho.WillMessage{Topic: c.WillTopic, Payload: c.WillPayload, QoS: 1}
		req.WillProperties = &paho.WillProperties{}
	}
	return req
}

func limits5(a *paho.Connack, d time.Duration) Limits {
	l := Limits{KeepAlive: d, Inflight: math.MaxUint16, PacketSize: alink.MaxPayloadBytes}
	if p := a.Properties; p != nil {
		if p.ServerKeepAlive != nil {
			l.KeepAlive = time.Duration(*p.ServerKeepAlive) * time.Second
		}
		if p.ReceiveMaximum != nil {
			l.Inflight = int(*p.ReceiveMaximum)
		}
		if p.MaximumPacketSize != nil {
			l.PacketSize = int(min(*p.MaximumPacketSize, alink.MaxPayloadBytes))
		}
	}
	return l
}

func (v *v5) Done() <-chan struct{} { return v.client.Done() }

func (v *v5) Subscribe(ctx context.Context, filters []string) ([]byte, error) {
	subs := make([]paho.SubscribeOptions, len(filters))
	for i, f := range filters {
		subs[i] = paho.SubscribeOptions{Topic: f, QoS: 1}
	}
	ack, err := v.client.Subscribe(ctx, &paho.Subscribe{Subscriptions: subs})
	// 单个自定义过滤器被拒绝时库也返回错误，交由连接层逐项处理。
	if ack != nil && len(ack.Reasons) == len(filters) {
		return ack.Reasons, nil
	}
	if err != nil {
		return nil, networkError(err)
	}
	return nil, ErrFrame
}

func (v *v5) Publish(ctx context.Context, name string, payload []byte, qos byte) (Await, error) {
	p := &packets.Publish{Topic: name, Payload: payload, QoS: qos, Properties: &packets.Properties{}}
	// 使用与 Client 相同的 Paho 会话分配报文标识符。按顺序同步写出，只并发等待确认。
	var reply chan packets.ControlPacket
	if qos > 0 {
		reply = make(chan packets.ControlPacket, 1)
		if err := v.session.AddToSession(ctx, p, reply); err != nil {
			return nil, networkError(err)
		}
	}
	if _, err := p.WriteTo(v.stream); err != nil {
		return nil, networkError(err)
	}
	v.ping.PacketSent()
	if qos == 0 {
		return nil, nil
	}
	return func(ctx context.Context) (byte, error) {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case response := <-reply:
			return ackCode(response)
		case <-v.Done():
			// Paho 在 clean start 断线时会清空整个在途表，不向响应通道发送结束标志。
			select {
			case response := <-reply:
				return ackCode(response)
			default:
				return 0, ErrLost
			}
		}
	}, nil
}

func (v *v5) Close(graceful bool) error {
	var err error
	if graceful {
		deadline := time.AfterFunc(time.Second, func() { _ = v.raw.Close() })
		err = v.client.Disconnect(&paho.Disconnect{})
		deadline.Stop()
	} else {
		_ = v.raw.Close()
	}
	<-v.client.Done()
	v.ping.stop()
	return errors.Join(err, v.session.Close())
}

// packetStream 由 Paho 在一次 WriteTo 期间加锁。将固定报头、可变报头、负载合并为一次网络写入，
// 避免一个 PUBLISH 在 WebSocket 上传成多个短帧；大包写出后释放临时内存。
type packetStream struct {
	net.Conn
	sync.Mutex
	buf      []byte
	expected int
	timeout  time.Duration
}

func (s *packetStream) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(s.buf) == 0 {
		n, width := binary.Uvarint(p[1:])
		if width < 1 || width > 4 || n+uint64(width+1) > alink.MaxPayloadBytes {
			return 0, ErrFrame
		}
		s.expected = int(n) + width + 1 //nolint:gosec // 总长度已限制在 256 KiB。
		if cap(s.buf) < s.expected {
			s.buf = make([]byte, 0, s.expected)
		}
	}
	s.buf = append(s.buf, p...)
	if len(s.buf) < s.expected {
		return len(p), nil
	}
	if err := s.SetWriteDeadline(time.Now().Add(s.timeout)); err != nil {
		return 0, err
	}
	_, err := s.Conn.Write(s.buf)
	s.buf = s.buf[:0]
	if cap(s.buf) > 128 {
		s.buf = nil
	}
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func ackCode(response packets.ControlPacket) (byte, error) {
	if ack, ok := response.Content.(*packets.Puback); ok {
		return ack.ReasonCode, nil
	}
	return 0, ErrLost
}
