package send

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"strings"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type amqpFrame struct {
	kind    byte
	channel uint16
	body    []byte
}

func amqp(kind byte, ch uint16, body []byte) []byte {
	if len(body) > maxFrame {
		return nil
	}
	b := binary.BigEndian.AppendUint16([]byte{kind}, ch)
	b = binary.BigEndian.AppendUint32(b, uint32(len(body)&0x7fffffff))
	return append(append(b, body...), 0xce)
}

func short(b []byte, s string) []byte {
	if len(s) > 255 {
		return nil
	}
	return append(append(b, byte(len(s)&0xff)), s...)
}

func long(b, v []byte) []byte {
	if len(v) > maxFrame {
		return nil
	}
	return append(binary.BigEndian.AppendUint32(b, uint32(len(v)&0x7fffffff)), v...)
}

func method(ch, class, id uint16, b []byte) []byte {
	head := binary.BigEndian.AppendUint16(nil, class)
	head = binary.BigEndian.AppendUint16(head, id)
	return amqp(1, ch, append(head, b...))
}

func nextAMQP(s *session) (amqpFrame, error) {
	for range 4 {
		header, err := s.read(7)
		if err != nil {
			return amqpFrame{}, err
		}
		n := int(binary.BigEndian.Uint32(header[3:]))
		b, err := s.read(n + 1)
		if err != nil || b[n] != 0xce {
			return amqpFrame{}, errFrame
		}
		if header[0] != 8 {
			return amqpFrame{header[0], binary.BigEndian.Uint16(header[1:]), b[:n]}, nil
		}
	}
	return amqpFrame{}, errFrame
}

func amqpMethod(s *session, ch, class uint16) (uint16, []byte, error) {
	f, err := nextAMQP(s)
	if err != nil {
		return 0, nil, err
	}
	if f.kind != 1 || f.channel != ch || len(f.body) < 4 || binary.BigEndian.Uint16(f.body) != class {
		return 0, nil, errFrame
	}
	return binary.BigEndian.Uint16(f.body[2:]), f.body[4:], nil
}

func amqpStep(s *session, ch, class, id uint16, args []byte) error {
	if err := s.write(method(ch, class, id, args)); err != nil {
		return err
	}
	got, _, err := amqpMethod(s, ch, class)
	if err != nil || got != id+1 {
		return errFrame
	}
	return nil
}

func amqpStart(b []byte) bool {
	if len(b) < 10 || b[0] != 0 || b[1] != 9 {
		return false
	}
	pos := 6 + int(binary.BigEndian.Uint32(b[2:]))
	if pos+4 > len(b) {
		return false
	}
	n := int(binary.BigEndian.Uint32(b[pos:]))
	if pos+4+n > len(b) {
		return false
	}
	return slices.Contains(strings.Fields(string(b[pos+4:pos+4+n])), "PLAIN")
}

func (a *attempt) amqpLogin(ctx context.Context, s *session) (int, error) {
	if err := s.write([]byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}); err != nil {
		return 0, err
	}
	id, start, err := amqpMethod(s, 0, 10)
	if err != nil || id != 10 || !amqpStart(start) {
		return 0, errFrame
	}
	authData := append(append([]byte{0}, a.m.Credential.Login...), 0)
	authData = append(authData, a.m.Credential.Secret...)
	defer clear(authData)
	// 显式请求认证失败回执。服务端可以返回 403，单凭断连仍无法判定密码被拒。
	feature := append(short(nil, "authentication_failure_close"), 't', 1)
	caps := long(append(short(nil, "capabilities"), 'F'), feature)
	reply := short(long(short(long(nil, caps), "PLAIN"), authData), "en_US")
	defer clear(reply)
	if err := a.check(ctx); err != nil {
		return 0, err
	}
	if err := s.write(method(0, 10, 11, reply)); err != nil {
		return 0, err
	}
	id, tune, err := amqpMethod(s, 0, 10)
	if id == 50 && len(tune) >= 7 && len(tune) == 7+int(tune[2]) && binary.BigEndian.Uint16(tune) == 403 {
		return 0, errAuth
	}
	if err != nil || id != 30 || len(tune) != 8 {
		return 0, errFrame
	}
	return a.amqpOpen(s, tune)
}

func (a *attempt) amqpOpen(s *session, tune []byte) (int, error) {
	frame := binary.BigEndian.Uint32(tune[2:])
	if frame == 0 || frame > 131072 {
		frame = 131072
	}
	if frame < 4096 {
		return 0, errFrame
	}
	binary.BigEndian.PutUint16(tune, 1)
	binary.BigEndian.PutUint32(tune[2:], frame)
	if err := s.write(method(0, 10, 31, tune)); err != nil {
		return 0, err
	}
	if err := amqpStep(s, 0, 10, 40, append(short(nil, a.m.Config.VHost), 0, 0)); err != nil {
		return 0, err
	}
	if err := amqpStep(s, 1, 20, 10, []byte{0}); err != nil {
		return 0, err
	}
	if err := amqpStep(s, 1, 85, 10, []byte{0}); err != nil {
		return 0, err
	}
	return int(frame) - 8, nil
}

const basicFlags = 0xb080

func properties(m *biz.Material) []byte { return orderedProperties(m, false) }

// AMQP field-table 无顺序语义。RabbitMQ 可以按键排序后回送，因此只接受这两个已知字段的两种顺序。
func orderedProperties(m *biz.Material, sorted bool) []byte {
	b := binary.BigEndian.AppendUint64([]byte{0, 60, 0, 0}, uint64(len(m.Payload)))
	b = short(binary.BigEndian.AppendUint16(b, basicFlags), "application/json")
	first := long(append(short(nil, "signature"), 'S'), []byte(m.Signature))
	second := long(append(short(nil, "payload_digest"), 'S'), []byte(digest(m)))
	if sorted {
		first, second = second, first
	}
	table := slices.Concat(first, second)
	b = append(long(b, table), 2)
	return short(b, m.ActionID)
}

func (a *attempt) rabbit(ctx context.Context, s *session) (biz.Outcome, error) {
	limit, err := a.amqpLogin(ctx, s)
	if err != nil {
		return biz.Outcome{}, err
	}
	a.pass(auth)
	if err := a.begin(ctx); err != nil {
		return biz.Outcome{}, err
	}
	m := a.m
	args := short([]byte{0, 0}, m.Config.Exchange)
	if m.Purpose == biz.ProbeOnly {
		// passive=true，绝不创建或更改拓扑。
		args = append(short(args, ""), 1, 0, 0, 0, 0)
		if err := amqpStep(s, 1, 40, 10, args); err != nil {
			return biz.Outcome{}, err
		}
		return outcome(biz.Confirmed, "EXCHANGE_VISIBLE"), nil
	}
	args = append(short(args, m.Config.RoutingKey), 1)
	if err := s.write(method(1, 60, 40, args)); err != nil {
		return biz.Outcome{}, err
	}
	if err := s.write(amqp(2, 1, properties(m))); err != nil {
		return biz.Outcome{}, err
	}
	for part := range slices.Chunk(m.Payload, limit) {
		if err := a.check(ctx); err != nil {
			return biz.Outcome{}, err
		}
		if err := s.write(amqp(3, 1, part)); err != nil {
			return biz.Outcome{}, err
		}
	}
	return rabbitConfirm(s, m)
}

func rabbitConfirm(s *session, m *biz.Material) (biz.Outcome, error) {
	returned := false
	for range 2 {
		id, b, err := amqpMethod(s, 1, 60)
		if err != nil {
			return biz.Outcome{}, err
		}
		switch id {
		case 50:
			if returned || !returnRoute(b, m) || !sameReturn(s, m) {
				return biz.Outcome{}, errFrame
			}
			returned = true
		case 80, 120:
			if len(b) != 9 || binary.BigEndian.Uint64(b) != 1 {
				return biz.Outcome{}, errFrame
			}
			if returned {
				return outcome(biz.Rejected, "UNROUTABLE"), nil
			}
			if id == 120 {
				return outcome(biz.Ambiguous, "BROKER_NACK"), nil
			}
			return biz.Result(biz.Confirmed, "PUBLISH_CONFIRMED", b), nil
		default:
			return biz.Outcome{}, errFrame
		}
	}
	return biz.Outcome{}, errFrame
}

func returnRoute(args []byte, m *biz.Material) bool {
	if len(args) < 3 || binary.BigEndian.Uint16(args) != 312 {
		return false
	}
	end := 3 + int(args[2])
	route := short(short(nil, m.Config.Exchange), m.Config.RoutingKey)
	return end < len(args) && bytes.Equal(args[end:], route)
}

func sameReturn(s *session, m *biz.Material) bool {
	f, err := nextAMQP(s)
	if err != nil || f.kind != 2 || f.channel != 1 ||
		(!bytes.Equal(f.body, properties(m)) && !bytes.Equal(f.body, orderedProperties(m, true))) {
		return false
	}
	pending := m.Payload
	for len(pending) > 0 {
		f, err = nextAMQP(s)
		if err != nil || f.kind != 3 || f.channel != 1 || len(f.body) == 0 || !bytes.HasPrefix(pending, f.body) {
			return false
		}
		pending = pending[len(f.body):]
	}
	return true
}
