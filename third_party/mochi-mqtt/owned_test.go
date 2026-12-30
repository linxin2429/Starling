//go:build go1.25

// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

func TestOwnedPublish(t *testing.T) {
	for _, first := range []string{"ack", "write", "stop"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := onDemandServer()
				h := new(directHook)
				require.NoError(t, s.AddHook(h, nil))
				a, b := net.Pipe()
				defer b.Close()
				cl := s.NewClient(a, "test", "test", false)
				defer cl.Stop(nil)
				var released atomic.Int32
				msg := directPublish("owned")
				sub := packets.Subscription{Qos: 1}
				qos, err := s.PublishOwnedToClient(cl, sub, msg, func() { released.Add(1) })
				require.NoError(t, err)
				require.Equal(t, byte(1), qos)
				synctest.Wait()
				require.Len(t, h.published, 1)
				out := h.published[0]
				require.Same(t, &msg.Payload[0], &out.Payload[0])
				ack := func() {
					require.NoError(t, s.processPuback(cl, packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: out.PacketID}))
				}
				write := func() {
					var buf bytes.Buffer
					require.NoError(t, out.PublishEncode(&buf))
					_, err := io.CopyN(io.Discard, b, int64(buf.Len()))
					require.NoError(t, err)
					synctest.Wait()
				}
				require.Zero(t, released.Load())
				switch first {
				case "ack":
					ack()
					require.Zero(t, released.Load())
					write()
				case "write":
					write()
					require.Zero(t, released.Load())
					ack()
				case "stop":
					cl.Stop(nil)
					synctest.Wait()
				}
				require.Equal(t, int32(1), released.Load())
				require.Zero(t, s.Info.Inflight)
				ack()
				require.Equal(t, int32(1), released.Load())
			})
		})
	}
}

type heldPublish struct {
	HookBase
	resume chan struct{}
}

func (*heldPublish) Provides(code byte) bool { return code == OnPacketEncode }

func (h *heldPublish) OnPacketEncode(_ *Client, pk packets.Packet) packets.Packet {
	<-h.resume
	return pk
}

func TestOwnedPublishCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := onDemandServer()
		h := &heldPublish{resume: make(chan struct{})}
		require.NoError(t, s.AddHook(h, nil))
		a, b := net.Pipe()
		defer b.Close()
		cl := s.NewClient(a, "test", "test", false)
		defer cl.Stop(nil)
		cl.State.Inflight.ResetSendQuota(2)
		var released atomic.Int32
		send := func(qos byte) error {
			_, err := s.PublishOwnedToClient(cl, packets.Subscription{Qos: qos}, directPublish(""), func() { released.Add(1) })
			return err
		}
		require.NoError(t, send(1))
		synctest.Wait()
		require.NoError(t, send(1))
		require.ErrorIs(t, send(1), packets.ErrQuotaExceeded)
		require.NoError(t, send(0))
		require.ErrorIs(t, send(0), packets.ErrPendingClientWritesExceeded)
		require.Equal(t, int32(2), released.Load())
		cl.Stop(nil)
		require.Zero(t, s.Info.Inflight)
		require.Equal(t, int32(4), released.Load(), "写者仍持有一份")
		close(h.resume)
		synctest.Wait()
		require.Equal(t, int32(5), released.Load())
		require.ErrorIs(t, send(1), packets.CodeDisconnect)
		require.Equal(t, int32(6), released.Load())
	})
}

func TestOwnedInflightReplacement(t *testing.T) {
	var released int
	table := NewInflights()
	msg := directPublish("")
	msg.PacketID = 1
	msg.Expiry = -1
	msg.OutboundLease = packets.NewOutboundLease(func() { released++ })
	require.True(t, table.Set(msg))
	releaseQueued(&msg)
	other := table.Clone()
	require.True(t, other.WithdrawPending(msg.PacketID))
	require.False(t, other.WithdrawPending(msg.PacketID))
	require.Zero(t, released)
	require.False(t, table.Set(packets.Packet{PacketID: msg.PacketID}))
	require.Equal(t, 1, released)
	require.True(t, table.Delete(msg.PacketID))
	require.Equal(t, 1, released)
}

func TestOwnedRequiresDemandWriter(t *testing.T) {
	s := newServer()
	cl := directClient(t, s, "legacy")
	defer cl.Stop(nil)
	var released int
	msg := directPublish("")
	_, err := s.PublishOwnedToClient(cl, packets.Subscription{}, msg, func() { released++ })
	require.Error(t, err)
	require.Equal(t, 1, released)
	_, err = s.PublishOwnedToClient(cl, packets.Subscription{}, msg, nil)
	require.Error(t, err)
	msg.OutboundLease = packets.NewOutboundLease(func() { released++ })
	out, err := s.PublishToClient(cl, packets.Subscription{}, msg)
	require.NoError(t, err)
	require.NotSame(t, &msg.Payload[0], &out.Payload[0])
	require.Nil(t, out.OutboundLease)
	msg.OutboundLease.Release()
	require.Equal(t, 2, released)
}

type payloadSocket struct {
	net.Conn
	writes, deadlines int
	held              []byte
	gate              <-chan struct{}
	secondErr         error
	short             bool
}

func (c *payloadSocket) SetWriteDeadline(time.Time) error {
	c.deadlines++
	return nil
}

func (c *payloadSocket) Write(p []byte) (int, error) {
	c.writes++
	if c.gate != nil && len(p) >= 64<<10 {
		c.held = p
		<-c.gate
		c.held = nil
	}
	if c.writes == 2 {
		if c.secondErr != nil {
			return 0, c.secondErr
		}
		if c.short {
			return len(p) - 1, nil
		}
	}
	return len(p), nil
}

func TestOwnedBlockedBroadcast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := onDemandServer()
		msg := directPublish("")
		msg.FixedHeader.Qos = 0
		msg.Payload = make([]byte, 64<<10)
		var wire bytes.Buffer
		require.NoError(t, msg.PublishEncode(&wire))
		gate := make(chan struct{})
		var released atomic.Int32
		var sockets [2]*payloadSocket
		for i := range sockets {
			a, b := net.Pipe()
			defer b.Close()
			sockets[i] = &payloadSocket{Conn: a, gate: gate}
			cl := s.NewClient(sockets[i], "test", "test", false)
			defer cl.Stop(nil)
			_, err := s.PublishOwnedToClient(cl, packets.Subscription{}, msg, func() { released.Add(1) })
			require.NoError(t, err)
		}
		synctest.Wait()
		ok := true
		for _, socket := range sockets {
			ok = ok && len(socket.held) == len(msg.Payload) && &socket.held[0] == &msg.Payload[0] &&
				socket.deadlines == 1 && socket.writes == 2
		}
		before := released.Load()
		close(gate)
		synctest.Wait()
		require.True(t, ok, "慢连接阻塞期间应直接持有同一份正文，不能再次复制进写缓冲")
		require.Zero(t, before)
		require.Equal(t, int32(2), released.Load())
		require.Equal(t, int64(2*wire.Len()), s.Info.BytesSent)
	})
}

func TestOwnedPayloadWriteFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"short", nil, io.ErrShortWrite},
		{"failure", net.ErrClosed, net.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := onDemandServer()
			a, b := net.Pipe()
			defer b.Close()
			socket := &payloadSocket{Conn: a, short: tc.err == nil, secondErr: tc.err}
			cl := s.NewClient(socket, "test", "test", false)
			defer cl.Stop(nil)
			msg := directPublish("")
			msg.Payload = make([]byte, 1025)
			var released int
			_, err := s.PublishOwnedToClient(cl, packets.Subscription{Qos: 1}, msg, func() { released++ })
			require.NoError(t, err)
			cl.State.writers.Wait()
			require.ErrorIs(t, cl.StopCause(), tc.want)
			require.ErrorIs(t, cl.WritePacket(msg), ErrConnectionClosed)
			require.Equal(t, 2, socket.writes)
			require.Equal(t, 1, socket.deadlines)
			require.Equal(t, 1, released)
			require.Zero(t, s.Info.Inflight)
			require.Zero(t, s.Info.MessagesSent)
		})
	}
}

func TestOwnedPayloadSizeBoundary(t *testing.T) {
	for _, tc := range []struct{ size, writes int }{{1024, 1}, {1025, 2}} {
		s := onDemandServer()
		a, b := net.Pipe()
		defer b.Close()
		socket := &payloadSocket{Conn: a}
		cl := s.NewClient(socket, "test", "test", false)
		defer cl.Stop(nil)
		cl.Properties.ProtocolVersion = 5
		msg := directPublish("")
		msg.ProtocolVersion, msg.PacketID = 5, 3
		msg.Properties.SubscriptionIdentifier = []int{35, 12345}
		msg.Payload = make([]byte, tc.size)
		msg.OutboundLease = packets.NewOutboundLease(func() {})
		defer msg.OutboundLease.Release()
		var wire bytes.Buffer
		require.NoError(t, msg.PublishEncode(&wire))
		msg.Mods.MaxSize = uint32(wire.Len() - 1)
		require.ErrorIs(t, cl.WritePacket(msg), packets.ErrPacketTooLarge)
		require.Zero(t, socket.writes)
		msg.Mods.MaxSize++
		require.NoError(t, cl.WritePacket(msg))
		require.Equal(t, tc.writes, socket.writes)
		require.Equal(t, int64(wire.Len()), s.Info.BytesSent)
		require.Equal(t, 2, socket.deadlines)
	}
}

func BenchmarkOwnedWrite(b *testing.B) {
	s := onDemandServer()
	a, r := net.Pipe()
	defer r.Close()
	cl := s.NewClient(&payloadSocket{Conn: a}, "test", "test", false)
	defer cl.Stop(nil)
	msg := directPublish("")
	msg.FixedHeader.Qos = 0
	msg.Payload = make([]byte, 64<<10)
	msg.OutboundLease = packets.NewOutboundLease(func() {})
	defer msg.OutboundLease.Release()
	b.ReportAllocs()
	for b.Loop() {
		if err := cl.WritePacket(msg); err != nil {
			b.Fatal(err)
		}
	}
}
