// Package sdkdevice 把场景中的设备操作映射到独立的 Go 设备 SDK 实例。
package sdkdevice

import (
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"math"
	"math/bits"
	"regexp"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
)

const (
	rawProperty byte = 1
	rawEvent    byte = 2
	rawBatch    byte = 3
	rawRequest  byte = 4
	rawResponse byte = 5
	rawAck      byte = 6
	rawFault    byte = 0x7e
)

var (
	errFrame  = errors.New("raw4 帧格式错误")
	idPattern = regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")
)

type frame struct {
	kind, ack byte
	id        string
	ts        uint64
	body      []byte
}

func (f frame) bytes() []byte {
	b := make([]byte, 0, 12+len(f.id)+len(f.body))
	b = append(b, 1, f.kind, f.ack, byte(len(f.id))) //nolint:gosec // G115：调用方已校验 64 字节上限
	b = append(b, f.id...)
	b = binary.BigEndian.AppendUint64(b, f.ts)
	return append(b, f.body...)
}

func parseFrame(b []byte) (frame, error) {
	if len(b) < 13 || b[0] != 1 || b[2] > 1 {
		return frame{}, errFrame
	}
	n := int(b[3])
	if n+12 > len(b) || !idPattern.Match(b[4:4+n]) {
		return frame{}, errFrame
	}
	f := frame{kind: b[1], ack: b[2], id: string(b[4 : 4+n]), ts: binary.BigEndian.Uint64(b[4+n:]), body: b[12+n:]}
	if f.ts >= 1<<53 || !f.valid() {
		return frame{}, errFrame
	}
	return f, nil
}

func (f frame) valid() bool {
	p := f.body
	switch f.kind {
	case rawProperty:
		return rowBytes(p) == len(p)
	case rawEvent:
		return len(p) == 8 && binary.BigEndian.Uint64(p) < 1<<53
	case rawBatch:
		return validBatch(p)
	case rawFault:
		if len(p) < 1 || p[0] < 1 || p[0] > 5 {
			return false
		}
		if p[0] == 3 {
			return len(p) >= 5 && rowBytes(p[5:]) > 0
		}
		return rowBytes(p[1:]) == len(p)-1
	default:
		return f.validResponse()
	}
}

func (f frame) validResponse() bool {
	p := f.body
	if f.ts != 0 {
		return false
	}
	switch f.kind {
	case rawRequest:
		return f.ack == 1 && method(p) != "" && jsontext.Value(p[2:]).IsValid()
	case rawResponse:
		return f.ack == 0 && len(p) >= 4 && method(p) != "" && jsontext.Value(p[4:]).IsValid()
	case rawAck:
		return f.ack == 0 && len(p) == 2
	default:
		return false
	}
}

func rowBytes(p []byte) int {
	if len(p) < 9 || p[8] > 7 || binary.BigEndian.Uint64(p) >= 1<<53 {
		return -1
	}
	n := 9 + 8*bits.OnesCount8(p[8])
	if n > len(p) {
		return -1
	}
	for i := 9; i < n; i += 8 {
		x := math.Float64frombits(binary.BigEndian.Uint64(p[i:]))
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return -1
		}
	}
	return n
}

func validBatch(p []byte) bool {
	if len(p) < 2 {
		return false
	}
	groups := p[0]
	p = p[1:]
	for range groups {
		if len(p) < 8 || binary.BigEndian.Uint64(p) >= 1<<53 {
			return false
		}
		n := rowBytes(p[8:])
		if n < 0 {
			return false
		}
		p = p[n+8:]
	}
	if len(p) == 0 || groups == 0 && p[0] == 0 || len(p) != 1+int(p[0])*16 {
		return false
	}
	for offset := 1; offset < len(p); offset += 8 {
		if binary.BigEndian.Uint64(p[offset:]) >= 1<<53 {
			return false
		}
	}
	return true
}

func method(p []byte) string {
	if len(p) < 2 {
		return ""
	}
	switch binary.BigEndian.Uint16(p) {
	case 0x100:
		return "thing.property.set"
	case 0x200:
		return "thing.property.get"
	case 0x301:
		return "thing.service.echo"
	case 0x302:
		return "thing.service.slow"
	case 0x303:
		return "thing.service.count"
	default:
		return ""
	}
}

func frameID(b []byte) (string, bool) {
	f, err := parseFrame(b)
	return f.id, err == nil && f.kind == rawRequest
}

func rawError(b []byte, code int) ([]byte, bool) {
	f, err := parseFrame(b)
	if err != nil || f.kind != rawRequest || code < 0 || code > math.MaxUint16 {
		return nil, false
	}
	return response(f.id, f.body[:2], uint16(code), []byte("{}")), true
}

func response(id string, operation []byte, code uint16, data []byte) []byte {
	p := binary.BigEndian.AppendUint16([]byte{operation[0], operation[1]}, code)
	return frame{kind: rawResponse, id: id, body: append(p, data...)}.bytes()
}

// 编码失败时平台退回 JSON 应答，解码失败时其中的 ID 可以为空。
func decodeAck(b []byte) (string, int, error) {
	if len(b) > 0 && b[0] == 1 {
		f, err := parseFrame(b)
		if err != nil || f.kind != rawAck {
			return "", 0, errFrame
		}
		return f.id, int(binary.BigEndian.Uint16(f.body)), nil
	}
	var r struct {
		ID   string `json:"id"`
		Code int    `json:"code"`
	}
	if json.Unmarshal(b, &r) != nil || r.Code <= 0 || r.ID != "" && !idPattern.MatchString(r.ID) {
		return "", 0, errFrame
	}
	return r.ID, r.Code, nil
}

// encodeRaw 的输入都由 load.Generator 产生。整数限制在正的 JavaScript 安全整数内。
func encodeRaw(m load.Message, id string, perMS int) ([]byte, error) {
	if !idPattern.MatchString(id) || m.Timestamp < 0 || m.Seq < 0 || m.EventNo < 0 {
		return nil, errFrame
	}
	if m.Kind == load.Reply {
		return response(id, []byte{1, 0}, 200, []byte("{}")), nil
	}
	f := frame{id: id, ts: uint64(m.Timestamp), ack: 1}
	switch m.Kind {
	case load.Property:
		if !validWidth(m.Width) {
			return nil, errFrame
		}
		f.kind, f.body = propertyPrefix(m, perMS)
		f.body = appendProperties(f.body, uint64(m.Seq), m.Width)
	case load.Event:
		f.kind = rawEvent
		f.body = binary.BigEndian.AppendUint64(nil, uint64(m.EventNo))
	case load.Batch:
		if m.Properties > 0 && (m.Width < 1 || m.Width > 4) {
			return nil, errFrame
		}
		f.kind = rawBatch
		f.body = appendBatch(m, f.ts, uint64(m.Seq), uint64(m.EventNo))
	default:
		return nil, errFrame
	}
	if !f.valid() {
		return nil, errFrame
	}
	return padFrame(f, m)
}

func propertyPrefix(m load.Message, perMS int) (byte, []byte) {
	a := m.Fault
	if a == nil {
		return rawProperty, nil
	}
	p := []byte{faultCode(a.Fault)}
	if a.Fault == "busy" {
		p = binary.BigEndian.AppendUint32(p, load.Loops(perMS, a.DecodeCost))
	}
	return rawFault, p
}

func padFrame(f frame, m load.Message) ([]byte, error) {
	b := f.bytes()
	if a := m.Fault; a != nil && a.FrameBytes > 0 {
		if len(b) > a.FrameBytes {
			return nil, errors.New("busy 的 frame_bytes 不足以容纳实际帧")
		}
		b = append(b, make([]byte, a.FrameBytes-len(b))...)
	}
	return b, nil
}

func faultCode(action string) byte {
	switch action {
	case "loop":
		return 1
	case "alloc":
		return 2
	case "busy":
		return 3
	case "native":
		return 4
	case "regex":
		return 5
	default:
		return 0
	}
}

func appendProperties(b []byte, seq uint64, width int) []byte {
	b = binary.BigEndian.AppendUint64(b, seq)
	b = append(b, (1<<(width-1))-1)
	for i := 1; i < width; i++ {
		x := value(int64(seq), i) //nolint:gosec // G115：seq 由正 int64 传入
		b = binary.BigEndian.AppendUint64(b, math.Float64bits(x))
	}
	return b
}

func value(seq int64, column int) float64 { return float64(seq%1000) + float64(column)/10 }

func appendBatch(m load.Message, ts, seq, event uint64) []byte {
	b := []byte{byte(m.Properties)} //nolint:gosec // G115：场景约束为 0～255
	for range m.Properties {
		b = binary.BigEndian.AppendUint64(b, ts)
		b = appendProperties(b, seq, m.Width)
		seq++
		ts++
	}
	b = append(b, byte(m.Events)) //nolint:gosec // G115：场景约束为 0～255
	for range m.Events {
		b = binary.BigEndian.AppendUint64(b, ts)
		b = binary.BigEndian.AppendUint64(b, event)
		event++
		ts++
	}
	return b
}
func validWidth(width int) bool { return width >= 1 && width <= 4 }
