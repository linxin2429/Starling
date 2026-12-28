package send

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func mqttLength(n int) []byte {
	if n < 0 || n > maxFrame {
		return nil
	}
	var b []byte
	for n >= 128 {
		b = append(b, byte(n%128)|128)
		n /= 128
	}
	return append(b, byte(n&127))
}

func readLength(next io.ByteReader) (int, error) {
	total := 0
	for i := range 4 {
		digit, err := next.ReadByte()
		if err != nil {
			return 0, err
		}
		total += int(digit&127) << (i * 7)
		if digit < 128 {
			if total > maxFrame || i > 0 && digit == 0 {
				return 0, errFrame
			}
			return total, nil
		}
	}
	return 0, errFrame
}

func mqttFrame(kind byte, data []byte) []byte {
	frame := append([]byte{kind}, mqttLength(len(data))...)
	return append(frame, data...)
}

func mqttString(b []byte, v string) []byte {
	// 输入长度均由协议配置和 32 KiB 业务上限预先约束。
	if len(v) > 65535 {
		return nil
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(v)&0xffff))
	return append(b, v...)
}

func mqttConnect(c *biz.Credential) []byte {
	// MQTT 5，Clean Start，用户名和口令，无遗嘱，会话过期默认为零。
	b := append(mqttString(nil, "MQTT"), 5, 0xc2, 0, 10, 0)
	b = mqttString(b, idgen.Compact(idgen.New()))
	b = mqttString(b, c.Login)
	b = mqttString(b, string(c.Secret))
	return mqttFrame(0x10, b)
}

func mqttPublish(m *biz.Material) []byte {
	b := append(mqttString(nil, m.Config.Topic), 0, 1)
	var props []byte
	for _, pair := range [][2]string{{"messageId", m.ActionID}, {
		"signature",
		m.Signature,
	}, {"payloadDigest", digest(m)}} {
		props = append(props, 0x26)
		props = mqttString(props, pair[0])
		props = mqttString(props, pair[1])
	}
	b = append(b, mqttLength(len(props))...)
	b = append(b, props...)
	return mqttFrame(0x32, append(b, m.Payload...))
}

func mqttRead(s *session, kind byte) ([]byte, error) {
	head, err := s.r.ReadByte()
	if err != nil || head != kind {
		return nil, errFrame
	}
	n, err := readLength(s.r)
	if err != nil {
		return nil, err
	}
	return s.read(n)
}

func (a *attempt) mqtt(ctx context.Context, s *session) (biz.Outcome, error) {
	connect := mqttConnect(&a.m.Credential)
	defer clear(connect)
	if err := a.check(ctx); err != nil {
		return biz.Outcome{}, err
	}
	if err := s.write(connect); err != nil {
		return biz.Outcome{}, err
	}
	ack, err := mqttRead(s, 0x20)
	if err != nil || len(ack) < 3 || ack[0] != 0 {
		return biz.Outcome{}, errFrame
	}
	limit := uint32(maxFrame)
	if ack[1] != 0 || !mqttLimits(ack[2:], true, &limit) {
		return biz.Outcome{}, errAuth
	}
	a.pass(auth)
	if a.m.Purpose == biz.ProbeOnly {
		if err := a.begin(ctx); err != nil {
			return biz.Outcome{}, err
		}
		return outcome(biz.Confirmed, "CONNECTED"), s.write([]byte{0xe0, 0})
	}
	publish := mqttPublish(a.m)
	defer clear(publish)
	if uint64(len(publish)) > uint64(limit) {
		return outcome(biz.Rejected, "MQTT_PACKET_LIMIT"), nil
	}
	if err := a.begin(ctx); err != nil {
		return biz.Outcome{}, err
	}
	if err := s.write(publish); err != nil {
		return biz.Outcome{}, err
	}
	ack, err = mqttRead(s, 0x40)
	if err != nil {
		return biz.Outcome{}, err
	}
	o := mqttAck(ack)
	// 已读取完整 PUBACK，正常断开失败不抹掉业务确认。
	_ = s.write([]byte{0xe0, 0})
	return o, nil
}

func mqttAck(b []byte) biz.Outcome {
	if len(b) < 2 || binary.BigEndian.Uint16(b) != 1 || len(b) > 3 && !mqttProperties(b[3:], false) {
		return outcome(biz.Ambiguous, "PUBACK_INVALID")
	}
	if len(b) == 2 || b[2] == 0 {
		return biz.Result(biz.Confirmed, "QOS1_ACCEPTED", b)
	}
	switch b[2] {
	case 0x10:
		return biz.Result(biz.Confirmed, "NO_SUBSCRIBERS", b)
	case 0x87:
		return outcome(biz.PolicyBlocked, "MQTT_PERMISSION")
	case 0x90, 0x99:
		return outcome(biz.Rejected, "MQTT_PAYLOAD")
	case 0x97:
		return outcome(biz.Retryable, "MQTT_QUOTA")
	}
	return outcome(biz.Ambiguous, "PUBACK_UNKNOWN")
}

func mqttProperties(data []byte, connect bool) bool {
	limit := uint32(maxFrame)
	return mqttLimits(data, connect, &limit)
}

func mqttLimits(data []byte, connect bool, limit *uint32) bool {
	r := bytes.NewReader(data)
	n, err := readLength(r)
	if err != nil || n != r.Len() {
		return false
	}
	var seen [256]bool
	for r.Len() > 0 {
		key, err := r.ReadByte()
		if err != nil || seen[key] && key != 0x26 {
			return false
		}
		seen[key] = true
		if !connect && key != 0x1f && key != 0x26 {
			return false
		}
		if !mqttProperty(r, key, limit) {
			return false
		}
	}
	return true
}

func mqttProperty(r *bytes.Reader, key byte, limit *uint32) bool {
	switch key {
	case 0x11, 0x27, 0x21:
		return mqttBound(r, key, limit)
	case 0x13, 0x22:
		return skip(r, 2)
	case 0x25, 0x28, 0x29, 0x2a:
		flag, err := r.ReadByte()
		return err == nil && flag <= 1
	case 0x24:
		qos, err := r.ReadByte()
		return err == nil && qos == 1
	case 0x12, 0x1a, 0x1f:
		return mqttText(r)
	case 0x26:
		if !mqttText(r) {
			return false
		}
		return mqttText(r)
	default:
		// 包括 Server Reference 与外部认证方法。
		return false
	}
}

func mqttBound(r *bytes.Reader, key byte, limit *uint32) bool {
	switch key {
	case 0x11:
		var expiry uint32
		return binary.Read(r, binary.BigEndian, &expiry) == nil && expiry == 0
	case 0x27:
		return binary.Read(r, binary.BigEndian, limit) == nil && *limit > 0
	default:
		var maxReceive uint16
		return binary.Read(r, binary.BigEndian, &maxReceive) == nil && maxReceive > 0
	}
}

func mqttText(r *bytes.Reader) bool {
	var n uint16
	if binary.Read(r, binary.BigEndian, &n) != nil || int(n) > r.Len() {
		return false
	}
	field := make([]byte, n)
	_, err := io.ReadFull(r, field)
	return err == nil && utf8.Valid(field) && !bytes.ContainsRune(field, 0)
}

func skip(r *bytes.Reader, n int) bool {
	if n > r.Len() {
		return false
	}
	_, err := r.Seek(int64(n), io.SeekCurrent)
	return err == nil
}
