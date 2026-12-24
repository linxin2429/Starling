// Package peertest 提供脚本化的 MQTT 测试对端，可在 testing/synctest 中精确控制确认和断线时机。
// 它直接读写固定报头和测试用字段，不复用客户端编解码逻辑。
package peertest

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"slices"
	"testing"
	"time"
)

// Peer 只允许测试脚本所在协程操纵。
type Peer struct {
	t      testing.TB
	conn   net.Conn
	rd     *bufio.Reader
	legacy bool
}

// New 将服务端的一侧连接绑定到当前用例。
func New(t testing.TB, conn net.Conn) *Peer {
	p := &Peer{t: t, conn: conn, rd: bufio.NewReader(conn)}
	t.Cleanup(p.Close)
	return p
}

// Close 模拟 TCP 直接断开。
func (p *Peer) Close() { _ = p.conn.Close() }

// Read 等待并检查下一帧，返回不含固定报头的内容。
func (p *Peer) Read(kind byte) []byte {
	p.t.Helper()
	p.must(p.conn.SetReadDeadline(time.Now().Add(3 * time.Minute)))
	head, err := p.rd.ReadByte()
	p.must(err)
	n, err := binary.ReadUvarint(p.rd)
	p.must(err)
	if n > 262144 || head != kind {
		p.t.Fatalf("收到 0x%02x, 长度 %d, 希望 0x%02x", head, n, kind)
	}
	b := make([]byte, n)
	_, err = io.ReadFull(p.rd, b)
	p.must(err)
	return b
}

// Send 将原始 MQTT 字节写到连接上。
func (p *Peer) Send(b []byte) {
	p.t.Helper()
	p.must(p.conn.SetWriteDeadline(time.Now().Add(3 * time.Minute)))
	_, err := p.conn.Write(b)
	p.must(err)
}

func (p *Peer) write(kind byte, b []byte) {
	p.t.Helper()
	frame := binary.AppendUvarint([]byte{kind}, uint64(len(b)))
	p.Send(append(frame, b...))
}

func (p *Peer) must(err error) {
	p.t.Helper()
	if err != nil {
		p.t.Fatal(err)
	}
}

func (p *Peer) field(r *bytes.Reader) []byte {
	var n uint16
	p.must(binary.Read(r, binary.BigEndian, &n))
	val := make([]byte, n)
	_, err := io.ReadFull(r, val)
	p.must(err)
	return val
}

func (p *Peer) properties(r *bytes.Reader) []byte {
	if p.legacy {
		return nil
	}
	n, err := binary.ReadUvarint(r)
	p.must(err)
	if n > 262144 {
		p.t.Fatal("属性过长")
	}
	b := make([]byte, n)
	_, err = io.ReadFull(r, b)
	p.must(err)
	return b
}

// Connect 保存待校验的 CONNECT 字段。
type Connect struct {
	Legacy                                  bool
	KeepAlive                               time.Duration
	ClientID, Username, Password, WillTopic string
	Properties, WillPayload                 []byte
}

// Handshake 检查干净会话、遗嘱 QoS 与保留标志，返回 CONNECT 各字段。
func (p *Peer) Handshake() Connect {
	p.t.Helper()
	r := bytes.NewReader(p.Read(0x10))
	if string(p.field(r)) != "MQTT" {
		p.t.Fatal("协议名错误")
	}
	version, err := r.ReadByte()
	p.must(err)
	if version != 5 && version != 4 {
		p.t.Fatal("协议版本错误")
	}
	p.legacy = version == 4
	flags, err := r.ReadByte()
	p.must(err)
	if flags&0x83 != 0x82 {
		p.t.Fatal("连接标志错误")
	}
	var keep uint16
	p.must(binary.Read(r, binary.BigEndian, &keep))
	c := Connect{Legacy: p.legacy, KeepAlive: time.Duration(keep) * time.Second, Properties: p.properties(r)}
	c.ClientID = string(p.field(r))
	if flags&4 != 0 {
		if flags&0x38 != 8 {
			p.t.Fatal("遗嘱标志错误")
		}
		p.properties(r)
		c.WillTopic = string(p.field(r))
		c.WillPayload = p.field(r)
	}
	c.Username = string(p.field(r))
	if flags&0x40 != 0 {
		c.Password = string(p.field(r))
	}
	if r.Len() != 0 {
		p.t.Fatal("CONNECT 尾部出现多余数据")
	}
	return c
}

// Connack 发送 CONNACK，可携带 MQTT 5 属性。
func (p *Peer) Connack(code byte, props ...byte) {
	body := []byte{0, code}
	if !p.legacy {
		body = binary.AppendUvarint(body, uint64(len(props)))
		body = append(body, props...)
	}
	p.write(0x20, body)
}

// Subscribe 等待订阅，返回报文标识符与按原始顺序排列的过滤器。
func (p *Peer) Subscribe() (uint16, []string) {
	p.t.Helper()
	r := bytes.NewReader(p.Read(0x82))
	var id uint16
	p.must(binary.Read(r, binary.BigEndian, &id))
	p.properties(r)
	var filters []string
	for r.Len() > 0 {
		filters = append(filters, string(p.field(r)))
		qos, err := r.ReadByte()
		p.must(err)
		if qos != 1 {
			p.t.Fatalf("订阅 QoS %d", qos)
		}
	}
	return id, filters
}

// Accept 返回 CONNACK 并对全部过滤器确认 QoS1，rejected 列出的过滤器除外。
func (p *Peer) Accept(required string, rejected ...string) {
	p.t.Helper()
	p.Connack(0)
	id, fs := p.Subscribe()
	if !slices.Contains(fs, required) {
		p.t.Fatalf("缺少系统订阅 %v", fs)
	}
	codes := make([]byte, len(fs))
	for i, f := range fs {
		codes[i] = 1
		if slices.Contains(rejected, f) {
			codes[i] = 0x80
		}
	}
	p.Suback(id, codes...)
}

// Suback 按过滤器顺序发送确认。
func (p *Peer) Suback(id uint16, codes ...byte) {
	b := binary.BigEndian.AppendUint16(nil, id)
	if !p.legacy {
		b = append(b, 0)
	}
	p.write(0x90, append(b, codes...))
}

// Publication 表示上行报文。
type Publication struct {
	Topic    string
	Payload  []byte
	PacketID uint16
}

// Published 等待上行报文，校验 DUP=0、Retain=0。
func (p *Peer) Published(qos byte) Publication {
	p.t.Helper()
	r := bytes.NewReader(p.Read(0x30 | (qos << 1)))
	m := Publication{Topic: string(p.field(r))}
	if qos == 1 {
		p.must(binary.Read(r, binary.BigEndian, &m.PacketID))
		if m.PacketID == 0 {
			p.t.Fatal("QoS1 标识符为 0")
		}
	}
	p.properties(r)
	var err error
	m.Payload, err = io.ReadAll(r)
	p.must(err)
	return m
}

// Ack 对上行报文发送确认。
func (p *Peer) Ack(m Publication, code byte) {
	b := binary.BigEndian.AppendUint16(nil, m.PacketID)
	if !p.legacy {
		b = append(b, code, 0)
	}
	p.write(0x40, b)
}

// Down 发送下行报文。报文标识符为 0 时使用 QoS0。
func (p *Peer) Down(topic string, payload []byte, id uint16) {
	kind := byte(0x30)
	if len(topic) > 65535 {
		p.t.Fatal("Topic 过长")
	}
	b := binary.BigEndian.AppendUint16(nil, uint16(len(topic))) //nolint:gosec // 长度已检查。
	b = append(b, topic...)
	if id != 0 {
		kind = 0x32
		b = binary.BigEndian.AppendUint16(b, id)
	}
	if !p.legacy {
		b = append(b, 0)
	}
	p.write(kind, append(b, payload...))
}

// Kick 以 MQTT 5 原因码断开连接。
func (p *Peer) Kick(code byte) { p.write(0xe0, []byte{code, 0}) }
