package send

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"strconv"
	"strings"
	"time"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func respCommand(args ...string) []byte {
	var buf bytes.Buffer
	buf.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, arg := range args {
		buf.WriteString("$" + strconv.Itoa(len(arg)) + "\r\n")
		buf.WriteString(arg)
		buf.WriteString("\r\n")
	}
	return buf.Bytes()
}

func (s *session) redisCommand(args ...string) ([]byte, error) {
	command := respCommand(args...)
	defer clear(command)
	if err := s.write(command); err != nil {
		return nil, err
	}
	line, err := s.line()
	if err != nil || len(line) == 0 {
		return nil, errFrame
	}
	switch line[0] {
	case '+':
		return line, nil
	case '-':
		code, _, _ := strings.Cut(string(line), " ")
		switch code {
		case "-WRONGPASS", "-NOAUTH", "-NOPERM", "-MOVED", "-ASK":
			return nil, errAuth
		default:
			return nil, errFrame
		}
	case '$':
		return s.bulk(string(line[1:]))
	default:
		return nil, errFrame
	}
}

func (s *session) bulk(raw string) ([]byte, error) {
	if raw == "-1" {
		return nil, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 || n > 128<<10 {
		return nil, errFrame
	}
	b, err := s.read(n + 2)
	if err != nil || !bytes.HasSuffix(b, []byte("\r\n")) {
		return nil, errFrame
	}
	return b[:n], nil
}

func (a *attempt) redis(ctx context.Context, s *session) (biz.Outcome, error) {
	m := a.m
	if err := a.check(ctx); err != nil {
		return biz.Outcome{}, err
	}
	reply, err := s.redisCommand("AUTH", m.Credential.Login, string(m.Credential.Secret))
	if err != nil {
		return biz.Outcome{}, err
	}
	if string(reply) != "+OK" {
		return biz.Outcome{}, errAuth
	}
	a.pass(auth)
	if err := a.begin(ctx); err != nil {
		return biz.Outcome{}, err
	}
	if m.Purpose == biz.ProbeOnly {
		reply, err = s.redisCommand("PING")
		if err != nil || string(reply) != "+PONG" {
			return biz.Outcome{}, errFrame
		}
		return outcome(biz.Confirmed, "PING"), nil
	}
	key := m.Config.Prefix + ":" + compact(m.TargetID) + ":" + compact(m.ActionID)
	if m.Purpose == biz.Send {
		body, err := row(m)
		if err != nil {
			return biz.Outcome{}, err
		}
		ttl := max(m.Config.DedupRetention, biz.EvidenceWindow)
		seconds := int64((ttl + time.Second - 1) / time.Second)
		value, err := s.redisCommand("SET", key, string(body), "NX", "EX", strconv.FormatInt(seconds, 10))
		if err != nil {
			return biz.Outcome{}, err
		}
		if string(value) == "+OK" {
			return biz.Result(biz.Confirmed, "VALUE_INSERTED", []byte(key)), nil
		}
		if value != nil {
			return biz.Outcome{}, errFrame
		}
	}
	if err := a.check(ctx); err != nil {
		return biz.Outcome{}, err
	}
	return a.redisRead(s, key)
}

func (a *attempt) redisRead(s *session, key string) (biz.Outcome, error) {
	value, err := s.redisCommand("GET", key)
	if err != nil {
		return biz.Outcome{}, err
	}
	if value == nil {
		if a.m.Purpose == biz.Query {
			return outcome(biz.Absent, "KEY_MISSING"), nil
		}
		return outcome(biz.Ambiguous, "CONDITION_FAILED"), nil
	}
	var doc document
	if !validRecord(value, &doc, a.m) {
		return outcome(biz.Conflict, "VALUE_MISMATCH"), nil
	}
	return compare(a.m, doc.Digest), nil
}

func validRecord(value []byte, doc *document, m *biz.Material) bool {
	return json.Unmarshal(value, doc) == nil && doc.ID == m.ActionID && doc.Target == m.TargetID &&
		sha256.Sum256(doc.Payload) == m.Digest && doc.Signature != ""
}
