// Package connector 为接入专项压测和故障演练提供隔离的 MQTT 5 探针。
// 探针不自动重连、不隐藏否定确认，便于把掉线和每一条成功确认归入明确的测量窗口。
package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"time"

	"github.com/eclipse/paho.golang/packets"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/protocol/topic"
)

// Device 持有设备登录所需的最少信息，私有口令不进入报告。
type Device struct {
	ProductKey, Name string
	secret           string
}

// ID 返回 MQTT ClientId。
func (d Device) ID() string { return d.ProductKey + "." + d.Name }

// String 避免向测试输出写入设备口令。
func (d Device) String() string { return d.ID() }

// GoString 与 String 使用同一脱敏规则。
func (d Device) GoString() string { return d.ID() }

// Pool 在 simulator 默认回环地址池 127.0.64.0/26 的 62 个可用地址间轮转。
type Pool struct{ dialers []*egress.Dialer }

// NewPool 构造仅能访问本机回环 MQTT 端口的拨号器。
func NewPool() (*Pool, error) {
	policy, err := egress.NewPolicy(egress.PolicyConfig{AllowCIDRs: []string{"127.0.0.1"}})
	if err != nil {
		return nil, err
	}
	p := &Pool{}
	for ip := byte(1); ip <= 62; ip++ {
		addr := netip.AddrFrom4([4]byte{127, 0, 64, ip})
		p.dialers = append(p.dialers, egress.NewDialer(policy, egress.WithLocalAddr(addr)))
	}
	return p, nil
}

// Status 表示明确收到的 MQTT 拒绝或断开，保留报文类型与原因码。
type Status struct {
	Packet string
	Code   byte
}

// Error 返回可写入报告的无凭据错误。
func (s *Status) Error() string { return fmt.Sprintf("%s 原因码 %#02x", s.Packet, s.Code) }

// Client 持有一条独立 TCP 连接。允许一个读者与一个写者并发操作。
type Client struct {
	wire   net.Conn
	device Device
}

// Connect 指定接入节点与来源地址序号。一次调用只尝试一次握手。
func (p *Pool) Connect(ctx context.Context, addr string, d Device, source int) (*Client, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host != "127.0.0.1" || source < 0 {
		return nil, errors.New("MQTT 目标必须是本机测试端口")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := p.dialers[source%len(p.dialers)].DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	c := &Client{wire: conn, device: d}
	if err := c.handshake(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

func (c *Client) handshake(ctx context.Context) error {
	id := c.device.ID()
	password := devicesign.NewPassword(id, id, time.Now().Add(time.Hour).Unix(), []byte(c.device.secret))
	p := &packets.Connect{
		ClientID: id, Username: id, UsernameFlag: true, PasswordFlag: true, Password: []byte(password),
		ProtocolName: "MQTT", ProtocolVersion: 5, CleanStart: true, KeepAlive: 1200, Properties: &packets.Properties{},
	}
	if err := c.write(ctx, p); err != nil {
		return err
	}
	packet, err := c.read(ctx)
	if err != nil {
		return err
	}
	ack, ok := packet.Content.(*packets.Connack)
	if !ok || ack.SessionPresent {
		return errors.New("未收到干净会话的 CONNACK")
	}
	if ack.ReasonCode != 0 {
		return &Status{Packet: "CONNACK", Code: ack.ReasonCode}
	}
	return nil
}

func deadline(ctx context.Context) time.Time {
	limit := time.Now().Add(15 * time.Second)
	if until, ok := ctx.Deadline(); ok && until.Before(limit) {
		return until
	}
	return limit
}

func (c *Client) write(ctx context.Context, p io.WriterTo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.wire.SetWriteDeadline(deadline(ctx)); err != nil {
		return err
	}
	_, err := p.WriteTo(c.wire)
	return err
}

func (c *Client) read(ctx context.Context) (*packets.ControlPacket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.wire.SetReadDeadline(deadline(ctx)); err != nil {
		return nil, err
	}
	p, err := packets.ReadPacket(c.wire)
	if err != nil {
		return nil, err
	}
	if d, ok := p.Content.(*packets.Disconnect); ok {
		return nil, &Status{Packet: "DISCONNECT", Code: d.ReasonCode}
	}
	return p, nil
}

// Publish 发送一条免业务应答属性上报，id=0 表示 QoS0，非零值用于 QoS1。
// 支持先发送一个在途窗口，再用 Ack 逐条核对有序确认。
func (c *Client) Publish(ctx context.Context, id uint16) error {
	return c.PublishID(ctx, id, idgen.Compact(idgen.New()))
}

// PublishID 指定业务消息 ID，在摘流后重试时沿用原始业务身份。
func (c *Client) PublishID(ctx context.Context, id uint16, businessID string) error {
	body, err := alink.EncodeRequest(alink.Request{
		ID: businessID, NoReply: true, Params: fmt.Appendf(nil, "{\"seq\":%d}", id),
	})
	if err != nil {
		return err
	}
	p := &packets.Publish{
		PacketID: id, Payload: body, Properties: &packets.Properties{},
		Topic: topic.Build(topic.KindPropertyPost, c.device.ProductKey, c.device.Name, ""),
	}
	if id != 0 {
		p.QoS = 1
	}
	return c.write(ctx, p)
}

// Ack 仅将相同 PacketID 的肯定 PUBACK 视为提交成功。
func (c *Client) Ack(ctx context.Context, id uint16) error {
	p, err := c.read(ctx)
	if err != nil {
		return err
	}
	ack, ok := p.Content.(*packets.Puback)
	if !ok || ack.PacketID != id {
		return fmt.Errorf("未收到按序 PUBACK，期望标识符 %d", id)
	}
	if ack.ReasonCode >= 0x80 {
		return &Status{Packet: "PUBACK", Code: ack.ReasonCode}
	}
	return nil
}

// Ping 验证对端实际仍持有会话。
func (c *Client) Ping(ctx context.Context) error {
	if err := c.write(ctx, &packets.Pingreq{}); err != nil {
		return err
	}
	p, err := c.read(ctx)
	if err != nil {
		return err
	}
	if _, ok := p.Content.(*packets.Pingresp); !ok {
		return errors.New("未收到 PINGRESP")
	}
	return nil
}

// Close 主动断开或发送 RST。清理已由对端关闭的故障连接时可直接使用 reset。
func (c *Client) Close(ctx context.Context, reset bool) error {
	var err error
	if reset {
		if tcp, ok := c.wire.(*net.TCPConn); ok {
			err = tcp.SetLinger(0)
		}
	} else {
		err = c.write(ctx, &packets.Disconnect{Properties: &packets.Properties{}})
	}
	return errors.Join(err, c.wire.Close())
}

// WaitDisconnect 等待服务端明确发送 DISCONNECT，TCP 直接断开不能算作优雅摘流。
// 该调用消费连接的终止报文，调用方此后只能关闭连接。
func (c *Client) WaitDisconnect(ctx context.Context) (byte, error) {
	until, ok := ctx.Deadline()
	if !ok {
		until = time.Now().Add(3 * time.Minute)
	}
	if err := c.wire.SetReadDeadline(until); err != nil {
		return 0, err
	}
	stop := context.AfterFunc(ctx, func() { _ = c.wire.SetReadDeadline(time.Now()) })
	defer stop()
	cp, err := packets.ReadPacket(c.wire)
	if err != nil {
		return 0, err
	}
	d, ok := cp.Content.(*packets.Disconnect)
	if !ok {
		return 0, errors.New("优雅摘流未收到 DISCONNECT")
	}
	return d.ReasonCode, nil
}
