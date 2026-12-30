// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

type pingHook struct {
	HookBase
	skip, reject          bool
	read, processed, sent int
}

func (h *pingHook) Provides(b byte) bool {
	return b == OnPacketRead || b == OnPacketProcessed || b == OnPacketSent
}

func (h *pingHook) SkipPingRead(*Client) bool { return h.skip }

func (h *pingHook) OnPacketRead(_ *Client, pk packets.Packet) (packets.Packet, error) {
	h.read++
	if h.reject {
		return pk, packets.ErrRejectPacket
	}
	return pk, nil
}

func (h *pingHook) OnPacketProcessed(*Client, packets.Packet, error) { h.processed++ }
func (h *pingHook) OnPacketSent(*Client, packets.Packet, []byte)     { h.sent++ }

type pingConn struct {
	recordingConn
	input *bytes.Reader
}

func (c *pingConn) Read(b []byte) (int, error)       { return c.input.Read(b) }
func (c *pingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *pingConn) SetWriteDeadline(time.Time) error { return nil }

func pingClient(t testing.TB, s *Server, frame ...byte) (*Client, *pingConn) {
	t.Helper()
	a, b := net.Pipe()
	c := &pingConn{recordingConn: recordingConn{Conn: a}, input: bytes.NewReader(frame)}
	cl := s.NewClient(c, "tcp", "ping", false)
	cl.Properties.ProtocolVersion = 5
	t.Cleanup(func() { cl.Stop(nil); b.Close() })
	return cl, c
}

func TestPingReadHooks(t *testing.T) {
	for _, tc := range []struct {
		name         string
		body         []byte
		skip, reject bool
		calls        int
	}{
		{"空心跳", nil, true, false, 0},
		{"带正文", []byte{1}, true, false, 1},
		{"普通钩子", nil, false, false, 1},
		{"拒绝", nil, false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newServer()
			s.Options.OnDemandWriteTimeout = time.Second
			h := &pingHook{skip: tc.skip, reject: tc.reject}
			require.NoError(t, s.AddHook(h, nil))
			cl, c := pingClient(t, s, append([]byte{0xc0, byte(len(tc.body))}, tc.body...)...)
			err := s.readClient(cl)
			require.Equal(t, tc.calls, h.read)
			require.EqualValues(t, 1, s.Info.PacketsReceived)
			require.EqualValues(t, 2+len(tc.body), s.Info.BytesReceived)
			if tc.reject {
				require.ErrorIs(t, err, packets.ErrRejectPacket)
				require.Zero(t, c.sent.Len())
				return
			}
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, 1, h.processed)
			require.Equal(t, 1, h.sent)
			require.Equal(t, []byte{0xd0, 0}, c.sent.Bytes())
			require.EqualValues(t, 1, s.Info.PacketsSent)
			require.EqualValues(t, 2, s.Info.BytesSent)
		})
	}
}

func TestPingPending(t *testing.T) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	cl, c := pingClient(t, s, 0xc0, 0, 0xc0, 0)
	cl.State.Inflight.ResetSendQuota(1)
	pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: "t", PacketID: 1, Expiry: -1}
	require.True(t, cl.State.Inflight.Set(pk))
	require.ErrorIs(t, s.readClient(cl), io.EOF)
	require.Equal(t, []byte{0xd0, 0, 0x32, 6, 0, 1, 't', 0, 1, 0, 0xd0, 0}, c.sent.Bytes())
	require.EqualValues(t, 3, s.Info.PacketsSent)
}

func TestPingReadHandler(t *testing.T) {
	s := newServer()
	h := &pingHook{skip: true}
	require.NoError(t, s.AddHook(h, nil))
	cl, c := pingClient(t, s, 0xc0, 0)
	err := cl.Read(func(client *Client, pk packets.Packet) error {
		require.Same(t, cl, client)
		require.Equal(t, byte(packets.Pingreq), pk.FixedHeader.Type)
		return io.ErrClosedPipe
	})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Equal(t, 1, h.read)
	require.Zero(t, c.sent.Len())
}

func TestPingRequiresAllHooks(t *testing.T) {
	s := newServer()
	first, second := &pingHook{skip: true}, &pingHook{reject: true}
	require.NoError(t, s.AddHook(first, nil))
	require.NoError(t, s.AddHook(second, nil))
	cl, c := pingClient(t, s, 0xc0, 0)
	require.ErrorIs(t, s.readClient(cl), packets.ErrRejectPacket)
	require.Equal(t, 1, first.read)
	require.Equal(t, 1, second.read)
	require.Zero(t, c.sent.Len())
}

type latePingHook struct {
	HookBase
	sent      bool
	processed []packets.Packet
}

func (h *latePingHook) Provides(code byte) bool {
	return code == OnPacketSent || code == OnPacketProcessed && h.sent
}

func (h *latePingHook) OnPacketSent(*Client, packets.Packet, []byte) { h.sent = true }

func (h *latePingHook) OnPacketProcessed(_ *Client, pk packets.Packet, _ error) {
	h.processed = append(h.processed, pk)
}

func TestPingHookEnabledAfterWrite(t *testing.T) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	h := new(latePingHook)
	require.NoError(t, s.AddHook(h, nil))
	cl, _ := pingClient(t, s, 0xc0, 0)
	require.ErrorIs(t, s.readClient(cl), io.EOF)
	require.True(t, h.sent)
	require.Len(t, h.processed, 1)
	require.Equal(t, byte(packets.Pingreq), h.processed[0].FixedHeader.Type)
	require.Equal(t, byte(5), h.processed[0].ProtocolVersion)
}

type disconnectBeforePong struct {
	HookBase
	server *Server
	err    error
}

func (*disconnectBeforePong) Provides(code byte) bool { return code == OnPacketEncode }

func (h *disconnectBeforePong) OnPacketEncode(cl *Client, pk packets.Packet) packets.Packet {
	if pk.FixedHeader.Type == packets.Pingresp {
		h.err = h.server.DisconnectClient(cl, packets.ErrSessionTakenOver)
	}
	return pk
}

func TestPingDisconnectLast(t *testing.T) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	h := &disconnectBeforePong{server: s}
	require.NoError(t, s.AddHook(h, nil))
	cl, c := pingClient(t, s, 0xc0, 0)
	require.ErrorIs(t, s.readClient(cl), ErrConnectionClosed)
	require.ErrorIs(t, h.err, packets.ErrSessionTakenOver)
	require.EqualValues(t, 1, s.Info.PacketsSent)
	require.Equal(t, byte(0xe0), c.sent.Bytes()[0])
	require.Equal(t, int(c.sent.Bytes()[1])+2, c.sent.Len())
}

func TestPingPacketSize(t *testing.T) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	cl, c := pingClient(t, s, 0xc0, 0)
	cl.Properties.Props.MaximumPacketSize = 1
	require.ErrorIs(t, s.readClient(cl), packets.ErrPacketTooLarge)
	require.Zero(t, c.sent.Len())
	require.Zero(t, s.Info.PacketsSent)
	require.ErrorIs(t, cl.StopCause(), packets.ErrPacketTooLarge)
}

func BenchmarkPingRead(b *testing.B) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	cl, c := pingClient(b, s)
	frame := []byte{0xc0, 0}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.input.Reset(frame)
		c.sent.Reset()
		if err := s.readClient(cl); err != io.EOF || !bytes.Equal(c.sent.Bytes(), []byte{0xd0, 0}) {
			b.Fatal(err)
		}
	}
}
