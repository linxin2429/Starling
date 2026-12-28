package send

import (
	"bytes"
	"encoding/binary"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func TestRedisConfirmation(t *testing.T) {
	for _, tc := range []struct {
		purpose, reply, kind, command string
	}{
		{biz.ProbeOnly, "+PONG\r\n", biz.Confirmed, "PING"},
		{biz.Send, "+OK\r\n", biz.Confirmed, "SET"},
		{biz.Send, "$-1\r\n$-1\r\n", biz.Ambiguous, "GET"},
		{biz.Query, "$-1\r\n", biz.Absent, "GET"},
		{biz.Query, "$2\r\n{}\r\n", biz.Conflict, "GET"},
	} {
		a := testAttempt(biz.Redis, tc.purpose)
		s, b := script([]byte("+OK\r\n" + tc.reply))
		o, err := a.exchange(t.Context(), s)
		require.NoError(t, err)
		require.Equal(t, tc.kind, o.Kind)
		require.Contains(t, b.String(), tc.command)
		if tc.purpose == biz.Send {
			require.Contains(t, b.String(), a.m.Signature)
			require.Contains(t, b.String(), "NX\r\n$2\r\nEX")
			require.Contains(t, b.String(), "2592000")
		} else {
			require.NotContains(t, b.String(), "\r\nSET\r\n")
		}
	}
	a := testAttempt(biz.Redis, biz.Send)
	body, err := row(a.m)
	require.NoError(t, err)
	scriptData := "+OK\r\n$-1\r\n$" + strconv.Itoa(len(body)) + "\r\n" + string(body) + "\r\n"
	s, _ := script([]byte(scriptData))
	out, err := a.redis(t.Context(), s)
	require.NoError(t, err)
	require.Equal(t, biz.Confirmed, out.Kind)
	for _, bad := range []string{"-MOVED 3 bad.example:80", "-ASK 4 bad.example", "-WRONGPASS rejected"} {
		a = testAttempt(biz.Redis, biz.Send)
		s, b := script([]byte(bad + "\r\n"))
		_, err = a.redis(t.Context(), s)
		require.ErrorIs(t, err, errAuth)
		require.NotContains(t, b.String(), "\r\nSET\r\n")
	}
	for _, bad := range []string{"?", ":100", "$999999", "$-5", "-OTHER", "$3\r\nabcd"} {
		s, _ := script([]byte(bad + "\r\n"))
		_, err = s.redisCommand("GET", "a")
		require.ErrorIs(t, err, errFrame)
	}
}

func TestMQTTConnectionLimits(t *testing.T) {
	for _, bad := range [][]byte{
		{0x27, 0, 0, 0, 0}, {0x21, 0, 0}, {0x11, 0, 0, 0, 1}, {0x25, 2}, {0x12, 0, 1, 0}, {0x12, 0, 1, 0xff},
	} {
		require.False(t, mqttProperties(append(mqttLength(len(bad)), bad...), true))
	}
	a := testAttempt(biz.MQTT, biz.Send)
	s, captured := script(mqttFrame(0x20, []byte{0, 0, 5, 0x27, 0, 0, 0, 100}))
	o, err := a.mqtt(t.Context(), s)
	require.NoError(t, err)
	require.Equal(t, biz.Rejected, o.Kind)
	require.Equal(t, "MQTT_PACKET_LIMIT", o.Reason)
	require.False(t, a.started.Load())
	require.NotContains(t, captured.String(), a.m.ActionID)
}

func TestMQTT(t *testing.T) {
	ctx := t.Context()
	greeting := mqttFrame(0x20, []byte{0, 0, 0})
	a := testAttempt(biz.MQTT, biz.ProbeOnly)
	s, b := script(greeting)
	o, err := a.exchange(ctx, s)
	require.NoError(t, err)
	require.Equal(t, biz.Confirmed, o.Kind)
	require.True(t, bytes.HasSuffix(b.Bytes(), []byte{0xe0, 0}))
	require.NotContains(t, b.String(), a.m.Config.Topic)
	for _, tc := range []struct {
		ack      []byte
		expected string
	}{
		{[]byte{0, 1}, biz.Confirmed},
		{[]byte{0, 1, 0, 0}, biz.Confirmed},
		{[]byte{0, 1, 0x10}, biz.Confirmed},
		{[]byte{0, 1, 0x87}, biz.PolicyBlocked},
		{[]byte{0, 1, 0x90}, biz.Rejected},
		{[]byte{0, 1, 0x97}, biz.Retryable},
		{[]byte{0, 1, 0x80}, biz.Ambiguous},
		{[]byte{0, 2}, biz.Ambiguous},
		{[]byte{0, 1, 0, 2, 0x1c, 0}, biz.Ambiguous},
	} {
		a = testAttempt(biz.MQTT, biz.Send)
		s, b = script(greeting, mqttFrame(0x40, tc.ack))
		o, err = a.exchange(ctx, s)
		require.NoError(t, err)
		require.Equal(t, tc.expected, o.Kind)
		require.Contains(t, b.String(), a.m.ActionID)
		require.Contains(t, b.String(), a.m.Signature)
		raw := mqttPublish(a.m)
		require.Equal(t, byte(0x32), raw[0])
		require.True(t, bytes.HasSuffix(raw, a.m.Payload))
	}
	for _, bad := range [][]byte{{0, 0x87, 0}, {0, 0, 3, 0x1c, 0, 0}, {0, 0, 2, 0x24, 0}} {
		a = testAttempt(biz.MQTT, biz.Send)
		s, b = script(mqttFrame(0x20, bad))
		_, err = a.mqtt(ctx, s)
		require.ErrorIs(t, err, errAuth)
		require.NotContains(t, b.String(), a.m.Config.Topic)
	}
}

func TestMQTTControls(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 16384, maxFrame} {
		got, err := readLength(bytes.NewReader(mqttLength(n)))
		require.NoError(t, err)
		require.Equal(t, n, got)
	}
	for _, raw := range [][]byte{{128}, {128, 0}, {128, 128, 128, 128}, {255, 255, 255, 127}} {
		_, err := readLength(bytes.NewReader(raw))
		require.Error(t, err)
	}
	props := []byte{0x13, 0, 10, 0x24, 1, 0x27, 0, 1, 0, 0, 0x25, 1, 0x12, 0, 1, 'a', 0x26, 0, 1, 'b', 0, 1, 'c'}
	require.True(t, mqttProperties(append(mqttLength(len(props)), props...), true))
	require.False(t, mqttProperties([]byte{2, 0x26, 0}, true))
	require.False(t, mqttProperties([]byte{4, 0x24, 1, 0x24, 1}, true))
	require.Nil(t, mqttString(nil, strings.Repeat("a", 65536)))
	require.Nil(t, mqttLength(-1))
}

func jetReply(inbox, body string) []byte {
	return []byte("MSG " + inbox + " 1 " + strconv.Itoa(len(body)) + "\r\n" + body + "\r\n")
}

// 先返回握手，再根据真实发出的临时收件箱构造精确回复，不打开任何 socket。
type jetWire struct {
	output bytes.Buffer
	input  bytes.Buffer
	reply  string
}

func (j *jetWire) Read(p []byte) (int, error) { return j.input.Read(p) }

func (j *jetWire) Write(b []byte) (int, error) {
	if bytes.HasPrefix(b, []byte("SUB ")) {
		fields := strings.Fields(string(b))
		j.input.WriteString("PING\r\nINFO {}\r\n")
		j.input.Write(jetReply(fields[1], j.reply))
	}
	return j.output.Write(b)
}

func TestExternalJetStream(t *testing.T) {
	for _, tc := range []struct{ purpose, reply, kind string }{
		{biz.Send, `{"stream":"EXTERNAL","seq":5,"duplicate":true}`, biz.Confirmed},
		{biz.Send, `{"stream":"wrong","seq":8}`, biz.Ambiguous},
		{biz.Send, `{"stream":"EXTERNAL","seq":0}`, biz.Ambiguous},
		{biz.Send, `{"error":{"code":400}}`, biz.Ambiguous},
		{biz.Send, `{"error":{"code":400,"err_code":10060}}`, biz.Rejected},
		{biz.Send, `{"stream":"other","seq":0,"error":{"code":400,"err_code":10060}}`, biz.Rejected},
		{biz.Send, `{"seq":3,"error":{"code":400,"err_code":10060}}`, biz.Ambiguous},
		{biz.ProbeOnly, `{"config":{"name":"EXTERNAL","subjects":["reports.cold"]}}`, biz.Confirmed},
		{biz.ProbeOnly, `{"config":{"name":"EXTERNAL","subjects":["other"]}}`, biz.Rejected},
	} {
		w := &jetWire{reply: tc.reply}
		w.input.WriteString("INFO {\"headers\":true,\"connect_urls\":[\"elsewhere.invalid:4222\"]}\r\nPONG\r\n")
		a := testAttempt(biz.NATS, tc.purpose)
		out, err := a.exchange(t.Context(), newSession(w))
		require.NoError(t, err)
		require.Equal(t, tc.kind, out.Kind)
		got := w.output.String()
		require.Contains(t, got, "PONG\r\n")
		require.NotContains(t, got, "elsewhere.invalid")
		if tc.purpose == biz.Send {
			require.Contains(t, got, "Nats-Msg-Id: "+a.m.ActionID)
			require.Contains(t, got, "Nats-Expected-Stream: EXTERNAL")
			require.Contains(t, got, "HPUB reports.cold")
		} else {
			require.Contains(t, got, "PUB $JS.API.STREAM.INFO.EXTERNAL")
			require.NotContains(t, got, "HPUB")
		}
	}
	for _, bad := range []string{"-ERR denied\r\n", "MSG other 1 0\r\n\r\n", strings.Repeat("INFO {}\r\n", 9)} {
		s, _ := script([]byte(bad))
		_, err := natsReply(s, "inbox")
		require.Error(t, err)
	}
	for _, bad := range []string{"-ERR\r\n", "INFO {}\r\n", "INFO {\"headers\":true}\r\n-ERR\r\n"} {
		s, _ := script([]byte(bad))
		_, err := testAttempt(biz.NATS, biz.ProbeOnly).jetstream(t.Context(), s)
		require.Error(t, err)
	}
}

func rabbitGreeting() []byte {
	start := long(long([]byte{0, 9, 0, 0, 0, 0}, []byte("PLAIN")), []byte("en_US"))
	return bytes.Join([][]byte{
		method(0, 10, 10, start), method(0, 10, 30, make([]byte, 8)),
		method(0, 10, 41, nil), method(1, 20, 11, nil), method(1, 85, 11, nil),
	}, nil)
}

func TestRabbitAuthentication(t *testing.T) {
	msg := long(long([]byte{0, 9, 0, 0, 0, 0}, []byte("PLAIN")), []byte("en_US"))
	refused := append(short(binary.BigEndian.AppendUint16(nil, 403), "access refused"), 0, 0, 0, 0)
	for _, tc := range []struct {
		reply []byte
		want  error
	}{
		{method(0, 10, 50, refused), errAuth},
		{method(0, 10, 50, refused[:2]), errFrame},
		{method(0, 10, 50, make([]byte, 7)), errFrame},
		{nil, errFrame},
	} {
		s, w := script(method(0, 10, 10, msg), tc.reply)
		a := testAttempt(biz.Rabbit, biz.Send)
		_, err := a.amqpLogin(t.Context(), s)
		require.ErrorIs(t, err, tc.want)
		require.Contains(t, w.String(), "authentication_failure_closet\x01")
		require.False(t, a.started.Load())
	}
}

func TestRabbitOrderedConfirms(t *testing.T) {
	ctx := t.Context()
	s, captured := script(rabbitGreeting(), method(1, 40, 11, nil))
	a := testAttempt(biz.Rabbit, biz.ProbeOnly)
	o, err := a.exchange(ctx, s)
	require.NoError(t, err)
	require.Equal(t, biz.Confirmed, o.Kind)
	require.NotContains(t, captured.String(), a.m.Config.RoutingKey)
	for _, tc := range []struct {
		method   uint16
		returned bool
		want     string
	}{
		{80, false, biz.Confirmed}, {80, true, biz.Rejected}, {120, false, biz.Ambiguous}, {120, true, biz.Rejected},
	} {
		a = testAttempt(biz.Rabbit, biz.Send)
		var returned []byte
		if tc.returned {
			returned = bytes.Join([][]byte{
				method(1, 60, 50, short(short(short([]byte{1, 56}, "NO_ROUTE"), a.m.Config.Exchange), a.m.Config.RoutingKey)),
				amqp(2, 1, orderedProperties(a.m, tc.method == 120)), amqp(3, 1, a.m.Payload),
			}, nil)
		}
		ack := method(1, 60, tc.method, append(binary.BigEndian.AppendUint64(nil, 1), 1))
		s, captured = script(rabbitGreeting(), amqp(8, 0, nil), returned, ack)
		o, err = a.exchange(ctx, s)
		require.NoError(t, err)
		require.Equal(t, tc.want, o.Kind)
		require.Contains(t, captured.String(), a.m.Config.RoutingKey)
		require.Contains(t, captured.String(), a.m.ActionID)
		require.Contains(t, captured.String(), a.m.Signature)
	}
}

func TestReturnTampering(t *testing.T) {
	m := testAttempt(biz.Rabbit, biz.Send).m
	require.False(t, returnRoute([]byte{1, 56, 255}, m))
	require.False(t, returnRoute(short(short([]byte{1, 56, 0}, "other"), m.Config.RoutingKey), m))
	for _, sorted := range []bool{true, false} {
		b := orderedProperties(m, sorted)
		s, _ := script(amqp(2, 1, b), amqp(3, 1, m.Payload))
		require.True(t, sameReturn(s, m))
		b[40] ^= 1
		s, _ = script(amqp(2, 1, b), amqp(3, 1, m.Payload))
		require.False(t, sameReturn(s, m))
		s, _ = script(amqp(2, 1, orderedProperties(m, sorted)), amqp(3, 1, []byte("other")))
		require.False(t, sameReturn(s, m))
	}
}

func TestRabbitInvalidFrames(t *testing.T) {
	a := testAttempt(biz.Rabbit, biz.Send)
	for _, bad := range [][]byte{
		method(2, 60, 80, nil), method(1, 60, 80, nil), method(1, 60, 50, []byte{0, 0, 0, 0}),
		method(1, 60, 10, nil), method(1, 40, 11, nil), amqp(2, 1, nil), bytes.Repeat(amqp(8, 0, nil), 4),
	} {
		s, _ := script(bad)
		_, err := rabbitConfirm(s, a.m)
		require.Error(t, err)
	}
	require.Nil(t, amqp(1, 0, make([]byte, maxFrame+1)))
	require.Nil(t, short(nil, strings.Repeat("a", 256)))
	require.Nil(t, long(nil, make([]byte, maxFrame+1)))
	require.False(t, amqpStart(nil))
	require.False(t, amqpStart([]byte{0, 9, 0, 0, 0, 9, 0, 0, 0, 0}))
	require.False(t, amqpStart([]byte{0, 9, 0, 0, 0, 0, 0, 0, 0, 5}))
	s, _ := script(nil)
	_, err := a.amqpOpen(s, []byte{0, 0, 0, 0, 2, 0, 0, 0})
	require.ErrorIs(t, err, errFrame)
	_, err = nextAMQP(s)
	require.ErrorIs(t, err, io.EOF)
}

func FuzzControlResponses(f *testing.F) {
	f.Add([]byte{0x40, 2, 0, 1})
	f.Add([]byte("INFO {}\r\n"))
	f.Add(rabbitGreeting())
	f.Add([]byte("$-1\r\n"))
	f.Fuzz(func(_ *testing.T, b []byte) {
		if len(b) > 65536 {
			return
		}
		s, _ := script(b)
		_, _ = mqttRead(s, 0x40)
		_ = mqttAck(b)
		_ = mqttProperties(b, true)
		s, _ = script(b)
		_, _ = nextAMQP(s)
		_ = amqpStart(b)
		s, _ = script(b)
		_, _ = natsReply(s, "_INBOX.test")
		s, _ = script(b)
		_, _ = s.redisCommand("PING")
	})
}
