package engine

import (
	"context"
	"crypto/x509"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const (
	testID    = "p0123456.device01"
	own       = "/p0123456/device01/user/"
	willTopic = "/sys/p0123456/device01/thing/event/property/post"
)

type harness struct {
	t                   *testing.T
	engine              *Engine
	client              *mqtt.Client
	wire                biz.Wire
	spec                biz.SessionSpec
	result              atomic.Pointer[biz.Result]
	callbacks           sync.WaitGroup
	draining, closed    atomic.Bool
	discard             atomic.Bool
	processed           atomic.Uint64
	qos2Finished        atomic.Uint64
	reservedBytes       atomic.Int64
	blockRead           atomic.Bool
	holdAck             atomic.Pointer[chan struct{}]
	connected, finished chan struct{}
	messages            chan *biz.Message
	delivered           chan uuid.UUID
	reason              biz.Reason
	withWill            bool
	rejectCode          byte
}

func newHarness(t *testing.T, version byte, chain ...*x509.Certificate) *harness {
	t.Helper()
	return harnessWithTransport(t, version, false, chain...)
}

func harnessWithTransport(t *testing.T, version byte, pipe bool, chain ...*x509.Certificate) *harness {
	t.Helper()
	h := &harness{
		t: t, connected: make(chan struct{}), finished: make(chan struct{}),
		messages: make(chan *biz.Message, 20), delivered: make(chan uuid.UUID, 10),
	}
	clk := clock.Real()
	cfg := conf.DefaultConfig().MQTT
	log := telemetry.NewLogger(slog.New(slog.DiscardHandler), clk)
	e, err := New(cfg, 64, h, clk, log, telemetry.New(prometheus.NewRegistry()))
	require.NoError(t, err)
	require.NoError(t, e.Start())
	h.engine = e
	s, c := testSocket(t, pipe)
	require.NoError(t, c.SetDeadline(time.Now().Add(5*time.Second)))
	server := mqtt.New(&mqtt.Options{Logger: slog.New(slog.DiscardHandler)})
	h.client = server.NewClient(c, "test", "test", false)
	h.client.Properties.ProtocolVersion = version
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(h.finished)
		_ = h.engine.ServeConnection(t.Context(), s, "tcp", chain, time.Now())
	})
	t.Cleanup(func() {
		h.client.Stop(nil)
		_ = s.Close()
		wg.Wait()
		h.callbacks.Wait()
		require.Zero(t, h.reservedBytes.Load(), "断开后仍持有上行字节额度")
		require.NoError(t, server.Close())
		require.NoError(t, h.engine.Close())
	})
	return h
}

func (h *harness) Draining() bool { return h.draining.Load() }
func (h *harness) Connect(_ context.Context, spec *biz.SessionSpec, w biz.Wire) biz.Handshake {
	h.wire = w
	h.spec = *spec
	result := biz.Handshake{Result: biz.Accepted, Session: h.Session()}
	if r := h.result.Load(); r != nil {
		result.Result = *r
	}
	if result.Result == biz.Accepted {
		result.Link = h
	}
	return result
}
func (h *harness) Rejected(_ biz.Session, _ biz.Result, code byte) { h.rejectCode = code }
func (h *harness) Session() biz.Session {
	return biz.Session{
		Device: biz.Device{Key: h.spec.Identity.Key, DeviceID: idgen.New()}, Node: "n1", Epoch: 123,
	}
}
func (h *harness) CanAcknowledge() bool { return h.Ready() }
func (h *harness) Ready() bool          { return !h.closed.Load() }
func (h *harness) Connected()           { close(h.connected) }
func (h *harness) Closed(reason biz.Reason, will bool, _ byte) {
	h.reason, h.withWill = reason, will
	h.closed.Store(true)
}
func (*harness) CanSubscribe(filter string) bool         { return strings.HasPrefix(filter, own) }
func (*harness) SubscriptionRejected(string, biz.Reason) {}
func (*harness) CanPublish(name string) bool             { return strings.HasPrefix(name, own) }
func (h *harness) Delivered(mid uuid.UUID, _ string)     { h.delivered <- mid }
func (h *harness) ReservePublish(ctx context.Context, size int, deadline time.Time) (func(), error) {
	if h.blockRead.Load() {
		ctx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	h.reservedBytes.Add(int64(size))
	return func() { h.reservedBytes.Add(-int64(size)) }, nil
}

func (h *harness) Publish(m *biz.Message, done func(biz.Ack)) biz.Ack {
	h.processed.Add(1)
	if !h.discard.Load() {
		h.messages <- m
	}
	ack := biz.Ack{Result: biz.Committed}
	switch {
	case m.Problem == biz.ACLDenied:
		ack = biz.Ack{Result: biz.Denied, Reason: m.Problem}
	case m.Problem != "":
		ack = biz.Ack{Result: biz.Malformed, Reason: m.Problem}
	case m.Topic == own+"unavailable":
		ack.Result = biz.Unavailable
	case m.Topic == own+"limited":
		ack.Result = biz.RateLimited
	case m.Topic == own+"invalid":
		ack.Result = biz.Invalid
	case m.Topic == own+"unsupported":
		ack.Result = biz.Unsupported
	}
	if m.QoS == 2 {
		ack.Finish = func() { h.qos2Finished.Add(1) }
	}
	if done != nil {
		if m.Topic == own+"immediate" {
			done(biz.Ack{Result: biz.Denied})
			return biz.Ack{Result: biz.Queued}
		}
		h.callbacks.Go(func() {
			if hold := h.holdAck.Load(); hold != nil {
				<-*hold
			}
			done(ack)
		})
		return biz.Ack{Result: biz.Queued}
	}
	return ack
}

func TestPublishWaitDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := harnessWithTransport(t, 5, true)
		h.blockRead.Store(true)
		h.establish(connectPacket())
		p, ok := h.wire.(*peer)
		require.True(t, ok)
		defer p.client.Stop(nil)
		conn := h.client.Net.Conn
		start := time.Now()
		require.NoError(t, conn.SetDeadline(start.Add(time.Minute)))
		<-time.After(10 * time.Second)
		_, err := conn.Write([]byte{0x32, 100})
		require.NoError(t, err)
		require.Equal(t, byte(0x8d), h.read(packets.Disconnect).ReasonCode)
		require.Equal(t, 45*time.Second, time.Since(start))
		<-h.finished
		require.Equal(t, biz.KeepaliveTimeout, h.reason)
	})
}

func TestImmediateAckRetainsBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := harnessWithTransport(t, 5, true)
		h.establish(connectPacket())
		pk := publish(own+"immediate", 1, 1)
		h.send(pk)
		synctest.Wait()
		require.Greater(t, h.reservedBytes.Load(), int64(len(pk.Payload)))
		require.Equal(t, byte(0x87), h.read(packets.Puback).ReasonCode)
		synctest.Wait()
		require.Zero(t, h.reservedBytes.Load())
	})
}

func TestPublishByteOwnership(t *testing.T) {
	h := newHarness(t, 5)
	ready := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(ready) })
	t.Cleanup(unblock)
	h.holdAck.Store(&ready)
	h.establish(connectPacket())
	pk := publish(own+"first", 1, 1)
	pk.FixedHeader.Dup = true
	h.send(pk)
	first := <-h.messages
	require.Equal(t, "1", first.Properties["mqtt.dup"])
	h.send(publish(own+"second", 1, 2))
	second := <-h.messages
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	h.read(packets.Pingresp)
	require.Nil(t, second.Properties)
	require.Greater(t, h.reservedBytes.Load(), int64(len(first.Payload)+len(second.Payload)))
	unblock()
	h.read(packets.Puback)
	h.read(packets.Puback)
	h.callbacks.Wait()
	h.send(publish(own+"third", 2, 3))
	h.read(packets.Pubrec)
	h.send(publish(own+"third", 2, 3))
	require.NotZero(t, h.read(packets.Pubrec).ReasonCode)
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	h.read(packets.Pingresp)
	require.Zero(t, h.reservedBytes.Load())
	reg := prometheus.NewRegistry()
	reg.MustRegister(h.engine.metrics.AckDuration)
	families, err := reg.Gather()
	require.NoError(t, err)
	require.EqualValues(t, 4, families[0].GetMetric()[0].GetHistogram().GetSampleCount())
}

func connectPacket() packets.Packet {
	return packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Connect},
		Connect: packets.ConnectParams{
			ProtocolName: []byte("MQTT"), ClientIdentifier: testID, Username: []byte(testID),
			UsernameFlag: true, PasswordFlag: true, Keepalive: 5,
			Password: []byte(devicesign.NewPassword(testID, testID, time.Now().Unix()+60, []byte(idgen.NewString()))),
		},
	}
}

func (h *harness) send(pk packets.Packet) {
	h.t.Helper()
	require.NoError(h.t, h.client.WritePacket(pk))
}

func (h *harness) read(expected byte) packets.Packet {
	h.t.Helper()
	var header packets.FixedHeader
	require.NoError(h.t, h.client.ReadFixedHeader(&header))
	require.Equal(h.t, expected, header.Type)
	pk, err := h.client.ReadPacket(&header)
	require.NoError(h.t, err)
	return pk
}

func (h *harness) establish(pk packets.Packet) packets.Packet {
	h.t.Helper()
	h.send(pk)
	ack := h.read(packets.Connack)
	require.Zero(h.t, ack.ReasonCode)
	select {
	case <-h.connected:
	case <-h.finished:
		h.t.Fatal("意外断开")
	}
	return ack
}

func publish(name string, qos byte, id uint16) packets.Packet {
	return packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos}, TopicName: name,
		PacketID: id, Payload: []byte("payload"),
	}
}

func TestNegotiationAndPublish(t *testing.T) {
	h := newHarness(t, 5)
	first := connectPacket()
	first.Properties = packets.Properties{
		TopicAliasMaximum: 12, ReceiveMaximum: 1, SessionExpiryIntervalFlag: true, SessionExpiryInterval: 600,
	}
	first.Connect.WillFlag, first.Connect.WillTopic = true, willTopic
	ack := h.establish(first)
	require.False(t, ack.SessionPresent)
	require.Equal(t, uint16(30), ack.Properties.ServerKeepAlive)
	require.Equal(t, uint16(8), ack.Properties.TopicAliasMaximum)
	require.Equal(t, uint32(262144), ack.Properties.MaximumPacketSize)
	require.True(t, ack.Properties.RetainAvailableFlag)
	require.True(t, ack.Properties.SharedSubAvailableFlag)
	require.True(t, ack.Properties.SessionExpiryIntervalFlag)
	require.Zero(t, ack.Properties.SessionExpiryInterval)
	require.Zero(t, ack.Properties.RetainAvailable)
	require.Equal(t, willTopic, h.spec.Will.Topic)
	require.Empty(t, h.spec.Will.Payload)
	require.Equal(t, testID, h.spec.Identity.ClientID())
	require.Equal(t, uint16(30), h.spec.KeepAlive)

	for i, name := range []string{own + "hello", ""} {
		pk := publish(name, 1, 1)
		pk.Properties = packets.Properties{TopicAlias: 1, TopicAliasFlag: true, ContentType: "text/plain"}
		h.send(pk)
		require.Zero(t, h.read(packets.Puback).ReasonCode)
		m := <-h.messages
		require.Equal(t, own+"hello", m.Topic, i)
		require.Equal(t, "text/plain", m.Properties["mqtt.content_type"])
	}
	for _, test := range []struct {
		name string
		code byte
	}{
		{"$SYS/secret", 0x87},
		{"$sYs/x", 0x87},
		{own + "unavailable", 0x83},
		{own + "limited", 0x97},
		{own + strings.Repeat("x", 256), 0x90},
	} {
		h.send(publish(test.name, 1, 2))
		require.Equal(t, test.code, h.read(packets.Puback).ReasonCode)
		require.Equal(t, test.name, (<-h.messages).Topic)
	}
	pk := publish(own+"oversized", 2, 3)
	pk.Properties.User = []packets.UserProperty{{Key: "z", Val: strings.Repeat("a", 4096)}}
	h.send(pk)
	require.Equal(t, byte(0x99), h.read(packets.Pubrec).ReasonCode)
	h.send(publish(own+"ok", 2, 4))
	require.Zero(t, h.read(packets.Pubrec).ReasonCode)
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: 4})
	require.Equal(t, uint16(4), h.read(packets.Pubcomp).PacketID)
	h.send(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Disconnect}, ReasonCode: 4,
		Properties: packets.Properties{SessionExpiryIntervalFlag: true, SessionExpiryInterval: 600},
	})
	<-h.finished
	require.Equal(t, biz.Disconnect, h.reason)
	require.True(t, h.withWill)
	require.Empty(t, h.engine.broker.Clients.GetAll())
}

func (h *harness) subscribe(identifier int, filters ...packets.Subscription) []byte {
	h.t.Helper()
	sub := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: 7, Filters: filters}
	if identifier != 0 {
		sub.Properties.SubscriptionIdentifier = []int{identifier}
	}
	h.send(sub)
	return h.read(packets.Suback).ReasonCodes
}

func TestDownlink(t *testing.T) {
	h := newHarness(t, 5)
	pk := connectPacket()
	pk.Properties = packets.Properties{MaximumPacketSize: 256, ReceiveMaximum: 1, TopicAliasMaximum: 8}
	h.establish(pk)
	name := own + "event"
	sub := packets.Subscription{Filter: name, Qos: 1}
	codes := h.subscribe(9,
		packets.Subscription{Filter: "$share/group/" + name}, packets.Subscription{Filter: "/other"}, sub, sub)
	require.Equal(t, []byte{0x9e, 0x87, 1, 1}, codes)
	fillers := make([]packets.Subscription, 98)
	for i := range fillers {
		fillers[i].Filter = own + strconv.Itoa(i)
	}
	require.Equal(t, make([]byte, len(fillers)), h.subscribe(0, fillers...))
	codes = h.subscribe(3, packets.Subscription{Filter: own + "#", Qos: 0}, packets.Subscription{Filter: own + "extra"})
	require.Equal(t, []byte{0, 0x97}, codes)
	peer, ok := h.wire.(*peer)
	require.True(t, ok)
	matches := peer.client.State.Subscriptions.GetAll()
	require.Len(t, matches, 100)
	require.NotContains(t, matches, "")
	require.NotContains(t, matches, "/other")
	require.NotContains(t, matches, own+"extra")
	require.Equal(t, []string{testID + "#123"}, h.engine.Subscribers(name))
	require.Empty(t, h.engine.Subscribers("/other"))
	admit := func(byte) biz.Receipt { return biz.Receipt{} }
	request := &biz.Outbound{
		Topic: name, QoS: 1, Payload: []byte("data"), MID: idgen.New(),
		Properties: map[string]string{
			"mqtt.user.y": "2", "mqtt.user.a": "1",
			"mqtt.content_type": "text/plain", "mqtt.response_topic": own + "reply",
		},
		Correlation: []byte("123"), Expires: time.Now().Add(time.Minute),
	}
	rejected := func(byte) biz.Receipt { return biz.Receipt{Result: biz.Limited} }
	require.Equal(t, biz.Limited, h.wire.Deliver(request, rejected).Result)
	require.Equal(t, biz.Written, h.wire.Deliver(request, admit).Result)
	sent := h.read(packets.Publish)
	require.Equal(t, name, sent.TopicName)
	require.Equal(t, byte(1), sent.FixedHeader.Qos)
	require.Equal(t, []int{3, 9}, sent.Properties.SubscriptionIdentifier)
	require.Equal(t, []packets.UserProperty{{Key: "a", Val: "1"}, {Key: "y", Val: "2"}}, sent.Properties.User)
	require.Equal(t, request.Correlation, sent.Properties.CorrelationData)
	require.Zero(t, sent.Properties.TopicAlias)
	require.Equal(t, own+"reply", sent.Properties.ResponseTopic)
	require.Positive(t, sent.Properties.MessageExpiryInterval)
	require.Equal(t, biz.Limited, h.wire.Deliver(request, admit).Result)
	h.send(publish(own+"inbound", 2, sent.PacketID))
	require.Zero(t, h.read(packets.Pubrec).ReasonCode)
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: sent.PacketID})
	require.Zero(t, h.read(packets.Pubcomp).ReasonCode)
	require.Empty(t, h.delivered)

	ack := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: sent.PacketID}
	h.send(ack)
	h.send(ack)
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	h.read(packets.Pingresp)
	require.Len(t, h.delivered, 1)
	require.Equal(t, request.MID, <-h.delivered)
	request.Topic = own + "other"
	require.Equal(t, "qos0_or_downgraded", h.wire.Deliver(request, admit).Detail)
	require.Zero(t, h.read(packets.Publish).FixedHeader.Qos)
	request.Payload = make([]byte, 256)
	require.Equal(t, "request_invalid", h.wire.Deliver(request, admit).Detail)
	request.Topic = "/other"
	require.Equal(t, biz.NotSubscribed, h.wire.Deliver(request, admit).Result)

	go h.wire.Disconnect(biz.SessionTakenOver)
	require.Equal(t, byte(0x8e), h.read(packets.Disconnect).ReasonCode)
	<-h.finished
	require.Equal(t, biz.SessionTakenOver, h.reason)
	require.False(t, h.withWill)
	require.Equal(t, biz.NoSession, h.wire.Deliver(request, admit).Result)
}

func TestHandshakeFailures(t *testing.T) {
	badID := func(pk *packets.Packet) { pk.Connect.Username = []byte("other") }
	unsupported := func(pk *packets.Packet) { pk.Properties.AuthenticationMethod = "enhanced" }
	will := func(pk *packets.Packet) { pk.Connect.WillFlag, pk.Connect.WillTopic = true, "invalid" }
	retain := func(pk *packets.Packet) {
		pk.Connect.WillFlag, pk.Connect.WillRetain, pk.Connect.WillTopic = true, true, willTopic
	}
	register := func(pk *packets.Packet) {
		password, err := devicesign.NewRegisterPassword("p0123456", "device01", time.Now().Unix()+60, "0123456789", []byte(idgen.NewString()))
		require.NoError(t, err)
		pk.Connect.Password = []byte(password)
	}
	for _, tc := range []struct {
		name    string
		version byte
		change  func(*packets.Packet)
		result  biz.Result
		code    byte
	}{
		{"mqtt3", 3, nil, "", 1},
		{"mqtt6", 6, nil, "", 0x84},
		{"client", 4, badID, "", 2},
		{"user", 5, badID, "", 0x85},
		{"method", 5, unsupported, "", 0x8c},
		{"will", 5, will, "", 0x87},
		{"retain", 5, retain, "", 0x9a},
		{"register", 5, register, "", 0x87},
		{"auth5", 5, nil, biz.AuthFailed, 0x86},
		{"auth311", 4, nil, biz.AuthFailed, 4},
		{"tenant", 5, nil, biz.TenantSuspended, 0x97},
		{"acl", 4, nil, biz.NotAuthorized, 5},
		{"busy", 4, nil, biz.Overloaded, 3},
		{"registry", 5, nil, biz.RegistryUnavailable, 0x88},
		{"draining", 5, nil, biz.Draining, 0x89},
		{"rate_limit", 5, nil, biz.RateLimited, 0x9f},
		{"banned", 5, nil, biz.Banned, 0x8a},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.version)
			pk := connectPacket()
			if tc.change != nil {
				tc.change(&pk)
			}
			if tc.result != "" {
				h.result.Store(&tc.result)
			}
			h.send(pk)
			if tc.version > 5 {
				h.client.Properties.ProtocolVersion = 5
			}
			require.Equal(t, tc.code, h.read(packets.Connack).ReasonCode)
			<-h.finished
			if tc.result != "" {
				require.Equal(t, tc.code, h.rejectCode)
			}
			require.Zero(t, h.engine.pending.Load())
			require.Zero(t, h.engine.reserved.Load())
		})
	}
}

func TestLegacyAndWill(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason biz.Reason
	}{
		{own + "unavailable", biz.UplinkFailed}, {own + "limited", biz.TooFrequent}, {"/other", biz.ProtocolError},
	} {
		h := newHarness(t, 4)
		pk := connectPacket()
		pk.Connect.Clean = false
		pk.Connect.Keepalive = 0
		pk.Connect.Password = nil
		pk.Connect.WillFlag, pk.Connect.WillRetain, pk.Connect.WillTopic = true, true, willTopic
		h.establish(pk)
		require.True(t, h.spec.WillRetainIgnored)
		require.Equal(t, uint16(1200), h.spec.KeepAlive)
		require.Equal(t, []byte{0x80, 0}, h.subscribe(0, packets.Subscription{Filter: "/other"}, packets.Subscription{Filter: own + "#"}))
		h.send(publish(tc.name, 1, 1))
		var b [1]byte
		_, err := h.client.Net.Conn.Read(b[:])
		require.Error(t, err)
		<-h.finished
		require.Equal(t, tc.reason, h.reason)
		require.Empty(t, h.engine.Subscribers(own+"demo"))
		require.Empty(t, h.engine.broker.Clients.GetAll())
	}
}

func TestConnackWriteFailure(t *testing.T) {
	h := harnessWithTransport(t, 5, true)
	h.send(connectPacket())
	h.client.Stop(nil)
	<-h.finished
	require.Equal(t, biz.ConnectionLost, h.reason)
	require.True(t, h.closed.Load())
	require.Empty(t, h.engine.broker.Clients.GetAll())
}

func TestBoundedDisconnect(t *testing.T) {
	h := harnessWithTransport(t, 5, true)
	h.establish(connectPacket())
	// 故意不读取服务端的 DISCONNECT。底层 net.Pipe 必须由独立计时器关闭。
	h.wire.Disconnect(biz.NodeDrain)
	<-h.finished
	require.Equal(t, biz.NodeDrain, h.reason)
	require.False(t, h.withWill)
}

// 协议用例默认走真实 TCP。只有需要阻塞写调用的测试使用同步管道。
func testSocket(t *testing.T, pipe bool) (net.Conn, net.Conn) {
	t.Helper()
	if pipe {
		return net.Pipe()
	}
	l, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	c, err := new(net.Dialer).DialContext(t.Context(), "tcp", l.Addr().String())
	require.NoError(t, err)
	s, err := l.Accept()
	require.NoError(t, err)
	return s, c
}
