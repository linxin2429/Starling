package gb28181

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// MediaTransport 是 SDP m= 行声明的媒体传输协议。
type MediaTransport string

// 媒体传输协议取值。
const (
	// TransportUDP 对应 "RTP/AVP"。
	TransportUDP MediaTransport = "UDP"
	// TransportTCP 对应 "TCP/RTP/AVP"（RFC 4571 分帧）。
	TransportTCP MediaTransport = "TCP"
)

// TCP 连接建立角色（RFC 4145 a=setup）。
const (
	SetupActive  = "active"
	SetupPassive = "passive"
)

// 媒体方向。
const (
	DirectionRecvOnly = "recvonly"
	DirectionSendOnly = "sendonly"
)

// SessionPlay 是实时点播的会话名（s=）。
const SessionPlay = "Play"

// MaxSDPSize 是可接受的 SDP 大小上限。
const MaxSDPSize = 8 << 10

// discardPort 是 RFC 4145 规定的主动方 TCP 端口占位值。
const discardPort = 9

// ErrSDP 表示 SDP 不合法。
var ErrSDP = errors.New("gb28181: invalid sdp")

// RTPMap 是一条 a=rtpmap 映射。
type RTPMap struct {
	PayloadType int
	Encoding    string
	ClockRate   int
}

// SDP 是 GB28181 点播使用的 SDP 子集：单个媒体段，附加 GB28181 私有的 y=（SSRC）与 f=（媒体参数）。
type SDP struct {
	// Origin 是 o= 的用户名，GB28181 中填平台或设备编码。
	Origin string
	// SessionName 是 s=，如 Play / Playback / Download。
	SessionName string
	// IP 是媒体地址（c=），只接受 IPv4/IPv6 字面量。
	IP string
	// Media 是媒体类型，通常为 video。
	Media string
	// Port 是媒体端口。
	Port int
	// Transport 是 UDP 或 TCP。
	Transport MediaTransport
	// Setup 是 TCP 模式下的 a=setup（active / passive）。
	Setup string
	// Direction 是 recvonly / sendonly。
	Direction string
	// RTPMaps 是 a=rtpmap 列表，顺序即 m= 行中的负载类型顺序。
	RTPMaps []RTPMap
	// SSRC 是 y= 字段（10 位十进制）。
	SSRC string
	// Format 是 f= 字段（可选）。
	Format string
}

// DefaultPSRTPMaps 是平台点播邀请中常用的负载类型：96 PS、97 MPEG4、98 H264。
func DefaultPSRTPMaps() []RTPMap {
	return []RTPMap{
		{PayloadType: 96, Encoding: "PS", ClockRate: 90000},
		{PayloadType: 97, Encoding: "MPEG4", ClockRate: 90000},
		{PayloadType: 98, Encoding: "H264", ClockRate: 90000},
	}
}

// Marshal 输出 CRLF 分隔的 SDP。
func (s SDP) Marshal() []byte {
	var b bytes.Buffer
	ipVer := "IP4"
	if ip := net.ParseIP(s.IP); ip != nil && ip.To4() == nil {
		ipVer = "IP6"
	}
	line := func(format string, args ...any) {
		fmt.Fprintf(&b, format, args...)
		b.WriteString("\r\n")
	}
	line("v=0")
	line("o=%s 0 0 IN %s %s", s.Origin, ipVer, s.IP)
	line("s=%s", s.SessionName)
	line("c=IN %s %s", ipVer, s.IP)
	line("t=0 0")
	pts := make([]string, 0, len(s.RTPMaps))
	for _, m := range s.RTPMaps {
		pts = append(pts, strconv.Itoa(m.PayloadType))
	}
	line("m=%s %d %s %s", s.mediaName(), s.Port, s.Transport.proto(), strings.Join(pts, " "))
	if s.Direction != "" {
		line("a=%s", s.Direction)
	}
	for _, m := range s.RTPMaps {
		line("a=rtpmap:%d %s/%d", m.PayloadType, m.Encoding, m.ClockRate)
	}
	if s.Transport == TransportTCP {
		if s.Setup != "" {
			line("a=setup:%s", s.Setup)
		}
		line("a=connection:new")
	}
	if s.SSRC != "" {
		line("y=%s", s.SSRC)
	}
	if s.Format != "" {
		line("f=%s", s.Format)
	}
	return b.Bytes()
}

func (s SDP) mediaName() string {
	if s.Media == "" {
		return "video"
	}
	return s.Media
}

func (t MediaTransport) proto() string {
	if t == TransportTCP {
		return "TCP/RTP/AVP"
	}
	return "RTP/AVP"
}

// ParseSDP 解析 GB28181 点播 SDP。只取第一个媒体段；未知的行类型被忽略，
// 但 v=、c=、m= 必须存在，端口必须在 0～65535 之间，y= 必须是合法 SSRC。
func ParseSDP(data []byte) (SDP, error) {
	if len(data) > MaxSDPSize {
		return SDP{}, fmt.Errorf("%w: too large (%d bytes)", ErrSDP, len(data))
	}
	p := sdpParser{}
	for raw := range strings.SplitSeq(string(data), "\n") {
		line := strings.TrimRight(raw, "\r")
		if line == "" {
			continue
		}
		if len(line) < 2 || line[1] != '=' {
			return SDP{}, fmt.Errorf("%w: malformed line %q", ErrSDP, line)
		}
		if err := p.line(line[0], line[2:]); err != nil {
			return SDP{}, err
		}
	}
	return p.finish()
}

type sdpParser struct {
	sdp        SDP
	version    bool
	connection bool
	inMedia    bool
	mediaSeen  bool
}

func (p *sdpParser) line(kind byte, value string) error {
	switch kind {
	case 'v':
		if value != "0" {
			return fmt.Errorf("%w: unsupported version %q", ErrSDP, value)
		}
		p.version = true
	case 'o':
		if f := strings.Fields(value); len(f) > 0 {
			p.sdp.Origin = f[0]
		}
	case 's':
		p.sdp.SessionName = value
	case 'c':
		return p.parseConnection(value)
	case 'm':
		if p.mediaSeen {
			// 只取第一个媒体段，之后的属性全部忽略。
			p.inMedia = false
			return nil
		}
		p.mediaSeen, p.inMedia = true, true
		return p.parseMedia(value)
	case 'a':
		if p.inMedia || !p.mediaSeen {
			return p.parseAttr(value)
		}
	case 'y':
		if _, err := ParseSSRC(value); err != nil {
			return fmt.Errorf("%w: %w", ErrSDP, err)
		}
		p.sdp.SSRC = value
	case 'f':
		p.sdp.Format = value
	}
	return nil
}

func (p *sdpParser) parseConnection(value string) error {
	f := strings.Fields(value)
	if len(f) != 3 || f[0] != "IN" || (f[1] != "IP4" && f[1] != "IP6") {
		return fmt.Errorf("%w: bad connection %q", ErrSDP, value)
	}
	if net.ParseIP(f[2]) == nil {
		return fmt.Errorf("%w: connection address must be an ip literal: %q", ErrSDP, f[2])
	}
	// 媒体级 c= 优先于会话级 c=。
	if !p.connection || p.inMedia {
		p.sdp.IP = f[2]
	}
	p.connection = true
	return nil
}

func (p *sdpParser) parseMedia(value string) error {
	f := strings.Fields(value)
	if len(f) < 4 {
		return fmt.Errorf("%w: bad media %q", ErrSDP, value)
	}
	port, err := strconv.Atoi(f[1])
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("%w: bad media port %q", ErrSDP, f[1])
	}
	p.sdp.Media, p.sdp.Port = f[0], port
	switch strings.ToUpper(f[2]) {
	case "RTP/AVP":
		p.sdp.Transport = TransportUDP
	case "TCP/RTP/AVP":
		p.sdp.Transport = TransportTCP
	default:
		return fmt.Errorf("%w: unsupported media proto %q", ErrSDP, f[2])
	}
	for _, pt := range f[3:] {
		n, err := strconv.Atoi(pt)
		if err != nil || n < 0 || n > 127 {
			return fmt.Errorf("%w: bad payload type %q", ErrSDP, pt)
		}
		p.sdp.RTPMaps = append(p.sdp.RTPMaps, RTPMap{PayloadType: n})
	}
	return nil
}

func (p *sdpParser) parseAttr(value string) error {
	name, arg, _ := strings.Cut(value, ":")
	switch name {
	case DirectionRecvOnly, DirectionSendOnly, "sendrecv":
		p.sdp.Direction = name
	case "setup":
		p.sdp.Setup = arg
	case "rtpmap":
		return p.parseRTPMap(arg)
	}
	return nil
}

func (p *sdpParser) parseRTPMap(arg string) error {
	ptStr, enc, ok := strings.Cut(arg, " ")
	if !ok {
		return fmt.Errorf("%w: bad rtpmap %q", ErrSDP, arg)
	}
	pt, err := strconv.Atoi(ptStr)
	if err != nil {
		return fmt.Errorf("%w: bad rtpmap payload type %q", ErrSDP, ptStr)
	}
	name, rate, _ := strings.Cut(enc, "/")
	clock, err := strconv.Atoi(strings.SplitN(rate, "/", 2)[0])
	if err != nil {
		return fmt.Errorf("%w: bad rtpmap clock rate %q", ErrSDP, rate)
	}
	for i := range p.sdp.RTPMaps {
		if p.sdp.RTPMaps[i].PayloadType == pt {
			p.sdp.RTPMaps[i].Encoding, p.sdp.RTPMaps[i].ClockRate = name, clock
			return nil
		}
	}
	// rtpmap 出现在 m= 之前或引用了 m= 中没有的负载类型：忽略。
	return nil
}

func (p *sdpParser) finish() (SDP, error) {
	switch {
	case !p.version:
		return SDP{}, fmt.Errorf("%w: missing v=", ErrSDP)
	case !p.connection:
		return SDP{}, fmt.Errorf("%w: missing c=", ErrSDP)
	case !p.mediaSeen:
		return SDP{}, fmt.Errorf("%w: missing m=", ErrSDP)
	}
	return p.sdp, nil
}
