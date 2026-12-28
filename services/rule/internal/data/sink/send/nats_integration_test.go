//go:build integration

package send

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"io"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 只连接本次临时 JetStream 的明文监听端口。旁路留取服务端单次返回，独立核对 PubAck 与持久消息。
func exchangeJetStream(t *testing.T, addr string, m biz.Material) (biz.Outcome, []byte) {
	t.Helper()
	ctx := t.Context()
	db := isolatedDatabase(t, addr)
	conn, err := db.client.Dialer().DialContext(ctx, "tcp", db.endpoint)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	var reply bytes.Buffer
	wire := struct {
		io.Reader
		io.Writer
	}{io.TeeReader(conn, &reply), conn}
	a := testAttempt(biz.NATS, m.Purpose)
	*a.m = m
	got, err := a.exchange(ctx, newSession(wire))
	require.NoError(t, err)
	require.True(t, a.started.Load())
	frames := bytes.Split(bytes.TrimSuffix(reply.Bytes(), []byte("\r\n")), []byte("\r\n"))
	require.GreaterOrEqual(t, len(frames), 4)
	require.True(t, bytes.HasPrefix(frames[len(frames)-2], []byte("MSG _INBOX.")))
	return got, frames[len(frames)-1]
}

func checkJetStreamAck(t *testing.T, addr string, m biz.Material, seq uint64, duplicate bool) {
	t.Helper()
	o, raw := exchangeJetStream(t, addr, m)
	require.Equal(t, biz.Confirmed, o.Kind)
	require.Equal(t, "JETSTREAM_STORED", o.Reason)
	require.Equal(t, sha256.Sum256(raw), o.Evidence)
	var ack jetstream.PubAck
	require.NoError(t, json.Unmarshal(raw, &ack))
	require.Equal(t, m.Config.Stream, ack.Stream)
	require.Equal(t, seq, ack.Sequence)
	require.Equal(t, duplicate, ack.Duplicate)
}

func checkJetStreamMessage(t *testing.T, msg *jetstream.RawStreamMsg, m *biz.Material) {
	t.Helper()
	require.Equal(t, m.Config.Subject, msg.Subject)
	require.Equal(t, m.Payload, msg.Data)
	require.Equal(t, m.ActionID, msg.Header.Get("Nats-Msg-Id"))
	require.Equal(t, m.Config.Stream, msg.Header.Get("Nats-Expected-Stream"))
	require.Equal(t, m.Signature, msg.Header.Get("X-Iot-Signature"))
	sum := sha256.Sum256(msg.Data)
	require.Equal(t, hex.EncodeToString(sum[:]), msg.Header.Get("X-Iot-Payload-Digest"))
	require.NoError(t, egress.VerifySignature(msg.Header.Get("X-Iot-Signature"), m.Credential.SigningKey,
		msg.Data, m.EventTime, 0))
}

type jetStreamDialer func(string, string) (net.Conn, error)

func (d jetStreamDialer) Dial(network, address string) (net.Conn, error) {
	return d(network, address)
}

func TestExternalJetStreamDelivery(t *testing.T) {
	endpoint := mqtest.StartNATS(t)
	server, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.Equal(t, "nats", server.Scheme)
	require.NotEmpty(t, server.Port())
	// 专用管理连接只负责建流和验证，不参与被测发布，也不使用平台消息总线。
	db := isolatedDatabase(t, server.Host)
	dial := jetStreamDialer(func(network, _ string) (net.Conn, error) {
		return db.client.Dialer().DialContext(t.Context(), network, db.endpoint)
	})
	nc, err := nats.Connect(endpoint, nats.NoReconnect(), nats.IgnoreDiscoveredServers(), nats.SkipHostLookup(), nats.SetCustomDialer(dial))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	item := *testAttempt(biz.NATS, biz.Send).m
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: item.Config.Stream, Subjects: []string{item.Config.Subject},
		Storage: jetstream.FileStorage, Duplicates: 2 * time.Minute,
	})
	require.NoError(t, err)

	probe := item
	probe.Purpose, probe.Payload = biz.ProbeOnly, nil
	got, _ := exchangeJetStream(t, server.Host, probe)
	require.Equal(t, biz.Confirmed, got.Kind)
	require.Equal(t, "STREAM_VISIBLE", got.Reason)
	probe.Config.Subject = "reports.other"
	got, _ = exchangeJetStream(t, server.Host, probe)
	require.Equal(t, biz.Rejected, got.Kind)
	require.Equal(t, "STREAM_MISMATCH", got.Reason)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	require.Zero(t, info.State.Msgs)

	checkJetStreamAck(t, server.Host, item, 1, false)
	checkJetStreamAck(t, server.Host, item, 1, true)
	first, err := stream.GetMsg(ctx, 1)
	require.NoError(t, err)
	checkJetStreamMessage(t, first, &item)

	// 已登记 subject 命中流但期望流名不一致，服务端必须返回显式错误，不能追加消息或形成成功证据。
	second := item
	second.ActionID = idgen.NewString()
	mismatch := second
	mismatch.Config.Stream = "OTHER"
	rejected, raw := exchangeJetStream(t, server.Host, mismatch)
	var ack struct {
		Error *jetstream.APIError `json:"error"`
	}
	require.NoError(t, json.Unmarshal(raw, &ack))
	require.NotNil(t, ack.Error)
	require.Equal(t, 400, ack.Error.Code)
	require.EqualValues(t, 10060, ack.Error.ErrorCode)
	require.Equal(t, biz.Rejected, rejected.Kind)
	require.Equal(t, "STREAM_MISMATCH", rejected.Reason)
	require.Zero(t, rejected.Evidence)
	info, err = stream.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(1), info.State.Msgs)

	checkJetStreamAck(t, server.Host, second, 2, false)
	next, err := stream.GetMsg(ctx, 2)
	require.NoError(t, err)
	checkJetStreamMessage(t, next, &second)
	info, err = stream.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(2), info.State.Msgs)
}
