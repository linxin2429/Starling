package send

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 外部 JetStream 仅支持预先登记的 TLS-first 监听器。忽略 INFO 内的发现地址。
func (a *attempt) jetstream(ctx context.Context, s *session) (biz.Outcome, error) {
	greeting, err := s.line()
	if err != nil || !bytes.HasPrefix(greeting, []byte("INFO ")) {
		return biz.Outcome{}, errFrame
	}
	var info struct {
		Headers bool `json:"headers"`
	}
	if json.Unmarshal(greeting[5:], &info) != nil || !info.Headers {
		return biz.Outcome{}, errFrame
	}
	if err := a.jetLogin(ctx, s); err != nil {
		return biz.Outcome{}, err
	}
	a.pass(auth)
	inbox := "_INBOX." + idgen.Compact(idgen.New())
	if err := a.begin(ctx); err != nil {
		return biz.Outcome{}, err
	}
	if err := s.write(natsFrame(a.m, inbox)); err != nil {
		return biz.Outcome{}, err
	}
	reply, err := natsReply(s, inbox)
	if err != nil {
		return biz.Outcome{}, err
	}
	return jetResult(a.m, reply), nil
}

func (a *attempt) jetLogin(ctx context.Context, s *session) error {
	cred := &a.m.Credential
	b, err := json.Marshal(map[string]any{
		"user": cred.Login, "pass": string(cred.Secret),
		"verbose": false, "pedantic": true, "headers": true, "protocol": 1, "tls_required": true,
	})
	if err != nil {
		return err
	}
	defer clear(b)
	if err := a.check(ctx); err != nil {
		return err
	}
	wire := bytes.Join([][]byte{[]byte("CONNECT "), b, []byte("\r\nPING\r\n")}, nil)
	defer clear(wire)
	if err := s.write(wire); err != nil {
		return err
	}
	ack, err := s.line()
	if err != nil {
		return err
	}
	if string(ack) != "PONG" {
		return errAuth
	}
	return nil
}

func natsFrame(m *biz.Material, inbox string) []byte {
	sub := "SUB " + inbox + " 1\r\nUNSUB 1 1\r\n"
	if m.Purpose == biz.ProbeOnly {
		return []byte(sub + "PUB $JS.API.STREAM.INFO." + m.Config.Stream + " " + inbox + " 0\r\n\r\n")
	}
	header := "NATS/1.0\r\nNats-Msg-Id: " + m.ActionID + "\r\nNats-Expected-Stream: " + m.Config.Stream +
		"\r\nX-Iot-Signature: " + m.Signature + "\r\nX-Iot-Payload-Digest: " + digest(m) + "\r\n\r\n"
	hpub := sub + "HPUB " + m.Config.Subject + " " + inbox + " " + strconv.Itoa(len(header)) + " " +
		strconv.Itoa(len(header)+len(m.Payload)) + "\r\n"
	return bytes.Join([][]byte{[]byte(hpub), []byte(header), m.Payload, []byte("\r\n")}, nil)
}

func natsReply(s *session, inbox string) ([]byte, error) {
	for range 8 {
		line, err := s.line()
		if err != nil {
			return nil, err
		}
		if string(line) == "PING" {
			if err := s.write([]byte("PONG\r\n")); err != nil {
				return nil, err
			}
			continue
		}
		if bytes.HasPrefix(line, []byte("INFO ")) {
			continue
		}
		if bytes.HasPrefix(line, []byte("-ERR")) {
			return nil, errAuth
		}
		fields := strings.Fields(string(line))
		if len(fields) != 4 || fields[0] != "MSG" || fields[1] != inbox || fields[2] != "1" {
			return nil, errFrame
		}
		return s.bulk(fields[3])
	}
	return nil, errFrame
}

func jetResult(m *biz.Material, body []byte) biz.Outcome {
	var ack struct {
		Stream   string `json:"stream"`
		Sequence uint64 `json:"seq"`
		Error    *struct {
			Code int `json:"code"`
			ID   int `json:"err_code"`
		} `json:"error"`
		Config struct {
			Name     string   `json:"name"`
			Subjects []string `json:"subjects"`
		} `json:"config"`
	}
	if json.Unmarshal(body, &ack) != nil {
		return outcome(biz.Ambiguous, "JETSTREAM_UNCONFIRMED")
	}
	if ack.Error != nil {
		// JSStreamNotMatchErr 可带实际命中流名，不会发放存储序号。混有正序号时仍保留未决。
		if ack.Error.Code == 400 && ack.Error.ID == 10060 && ack.Sequence == 0 {
			return outcome(biz.Rejected, "STREAM_MISMATCH")
		}
		return outcome(biz.Ambiguous, "JETSTREAM_UNCONFIRMED")
	}
	if m.Purpose == biz.ProbeOnly {
		for _, subject := range ack.Config.Subjects {
			if ack.Config.Name == m.Config.Stream && subject == m.Config.Subject {
				return outcome(biz.Confirmed, "STREAM_VISIBLE")
			}
		}
		return outcome(biz.Rejected, "STREAM_MISMATCH")
	}
	if ack.Stream != m.Config.Stream || ack.Sequence == 0 {
		return outcome(biz.Ambiguous, "JETSTREAM_UNCONFIRMED")
	}
	return biz.Result(biz.Confirmed, "JETSTREAM_STORED", body)
}
