//go:build go1.25

// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

func onDemandServer() *Server {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	s.Options.Capabilities.MaximumClientWritesPending = 2
	return s
}

type pausedAck struct {
	HookBase
	entered, resume chan struct{}
}

func (h *pausedAck) Provides(code byte) bool { return code == OnPacketEncode }

func (h *pausedAck) OnPacketEncode(_ *Client, pk packets.Packet) packets.Packet {
	if pk.FixedHeader.Type == packets.Puback {
		close(h.entered)
		<-h.resume
	}
	return pk
}

type shortSocket struct {
	net.Conn
	writes int
}

func (s *shortSocket) Write(p []byte) (int, error) {
	s.writes++
	return len(p) - 1, nil
}

func TestOnDemandShortWrite(t *testing.T) {
	s := onDemandServer()
	h := &pausedAck{entered: make(chan struct{}), resume: make(chan struct{})}
	require.NoError(t, s.AddHook(h, nil))
	a, b := net.Pipe()
	defer b.Close()
	socket := &shortSocket{Conn: a}
	cl := s.NewClient(socket, "test", "test", false)
	defer cl.Stop(nil)
	// 控制报文已经通过入口检查。它在短写之后才拿到写锁。
	result := make(chan error, 1)
	go func() {
		result <- cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: 2})
	}()
	<-h.entered
	err := cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingresp}})
	close(h.resume)
	controlErr := <-result
	require.ErrorIs(t, err, io.ErrShortWrite)
	require.ErrorIs(t, controlErr, ErrConnectionClosed)
	require.ErrorIs(t, cl.StopCause(), io.ErrShortWrite)
	require.ErrorIs(t, s.readClient(cl), io.ErrShortWrite)
	require.Equal(t, 1, socket.writes)
}

type deadlineSocket struct {
	net.Conn
	writes, fail int
	cleared      []bool
}

func (s *deadlineSocket) SetWriteDeadline(t time.Time) error {
	s.cleared = append(s.cleared, t.IsZero())
	if len(s.cleared) == s.fail {
		return os.ErrInvalid
	}
	return nil
}

func (s *deadlineSocket) SetReadDeadline(time.Time) error { return os.ErrInvalid }

func (s *deadlineSocket) Write(p []byte) (int, error) {
	s.writes++
	return len(p), nil
}

func TestOnDemandConnackDeadline(t *testing.T) {
	s := onDemandServer()
	a, b := net.Pipe()
	defer b.Close()
	socket := &deadlineSocket{Conn: a, fail: 2}
	cl := s.NewClient(socket, "test", "test", false)
	defer cl.Stop(nil)
	require.NoError(t, s.SendConnack(cl, packets.CodeSuccess, false, nil))
	require.Equal(t, 1, socket.writes)
	require.Equal(t, []bool{false}, socket.cleared)
	require.False(t, cl.Closed())
	err := socket.SetWriteDeadline(time.Time{})
	require.ErrorIs(t, err, os.ErrInvalid)
	cl.StopWriteFailure(err)
	require.ErrorIs(t, cl.StopCause(), os.ErrInvalid)
	require.ErrorIs(t, s.readClient(cl), os.ErrInvalid)
}

func TestOnDemandDeadlineError(t *testing.T) {
	for _, tc := range []struct {
		name         string
		fail, writes int
		cleared      []bool
	}{
		{"成功后清空", 0, 1, []bool{false, true}},
		{"设置失败", 1, 0, []bool{false}},
		{"清空失败", 2, 1, []bool{false, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := onDemandServer()
			a, b := net.Pipe()
			defer b.Close()
			socket := &deadlineSocket{Conn: a, fail: tc.fail}
			cl := s.NewClient(socket, "test", "test", false)
			defer cl.Stop(nil)
			err := cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingresp}})
			if tc.fail > 0 {
				require.ErrorIs(t, err, os.ErrInvalid)
				require.ErrorIs(t, cl.StopCause(), os.ErrInvalid)
			} else {
				require.NoError(t, err)
				require.ErrorIs(t, s.readClient(cl), os.ErrInvalid)
			}
			require.Equal(t, tc.writes, socket.writes)
			require.Equal(t, tc.cleared, socket.cleared)
		})
	}
}

func TestOnDemandDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := onDemandServer()
		a, b := net.Pipe()
		defer b.Close()
		cl := s.NewClient(a, "test", "test", false)
		defer cl.Stop(nil)
		_, err := s.PublishToClient(cl, packets.Subscription{}, directPublish("blocked"))
		require.NoError(t, err)
		synctest.Wait()
		time.Sleep(900 * time.Millisecond)
		_, err = cl.refreshDeadline(1200)
		require.NoError(t, err)
		time.Sleep(101 * time.Millisecond)
		synctest.Wait()
		require.ErrorIs(t, cl.StopCause(), os.ErrDeadlineExceeded)
	})
}

func TestOnDemandQueuedEncodeError(t *testing.T) {
	s := onDemandServer()
	a, b := net.Pipe()
	defer b.Close()
	cl := s.NewClient(a, "test", "test", false)
	defer cl.Stop(nil)
	cl.Properties.Props.MaximumPacketSize = 1
	_, err := s.PublishToClient(cl, packets.Subscription{}, directPublish("oversize"))
	require.NoError(t, err)
	cl.State.writers.Wait()
	require.ErrorIs(t, cl.StopCause(), packets.ErrPacketTooLarge)
	require.ErrorIs(t, s.readClient(cl), packets.ErrPacketTooLarge)
}

func TestOnDemandQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := onDemandServer()
		a, b := net.Pipe()
		defer b.Close()
		cl := s.NewClient(a, "test", "test", false)
		defer cl.Stop(nil)
		require.Nil(t, cl.State.outbound)
		var want bytes.Buffer
		send := func(id byte) {
			p := directPublish("qos0")
			p.Payload = []byte{id}
			out, err := s.PublishToClient(cl, packets.Subscription{}, p)
			require.NoError(t, err)
			require.NoError(t, out.PublishEncode(&want))
		}
		read := func() {
			wire := make([]byte, want.Len())
			_, err := io.ReadFull(b, wire)
			require.NoError(t, err)
			require.Equal(t, want.Bytes(), wire)
			want.Reset()
		}
		send(1)
		synctest.Wait()
		send(2)
		send(3)
		synctest.Wait()
		require.Len(t, cl.State.pending, 2)
		_, err := s.PublishToClient(cl, packets.Subscription{}, directPublish("overflow"))
		require.ErrorIs(t, err, packets.ErrPendingClientWritesExceeded)
		read()
		// 写者交回执行权的前后均投递，无需下一条消息唤醒。
		send(4)
		read()
		synctest.Wait()
		require.False(t, cl.State.writing)
		require.Nil(t, cl.State.pending)
		send(5)
		read()
		send(6)
		send(7)
		synctest.Wait()
		cl.Stop(nil)
		cl.State.writers.Wait()
		_, err = s.PublishToClient(cl, packets.Subscription{}, directPublish("closed"))
		require.ErrorIs(t, err, packets.CodeDisconnect)
		require.Zero(t, cl.State.outboundQty)
		require.False(t, cl.State.writing)
		require.Nil(t, cl.State.pending)
	})
}

func TestOnDemandStopRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := onDemandServer()
		const count = 32
		s.Options.Capabilities.MaximumClientWritesPending = count
		a, b := net.Pipe()
		defer b.Close()
		cl := s.NewClient(a, "test", "test", false)
		defer cl.Stop(nil)
		start := make(chan struct{})
		results := make(chan error, count)
		for i := 0; i < count; i++ {
			go func() {
				<-start
				_, err := s.PublishToClient(cl, packets.Subscription{}, directPublish("racing"))
				results <- err
			}()
		}
		// 至少一条正在写，其他投递与 Stop、Wait 竞争。
		_, err := s.PublishToClient(cl, packets.Subscription{}, directPublish("active"))
		require.NoError(t, err)
		synctest.Wait()
		close(start)
		cl.Stop(nil)
		cl.State.writers.Wait()
		for i := 0; i < count; i++ {
			if err := <-results; err != nil {
				require.ErrorIs(t, err, packets.CodeDisconnect)
			}
		}
		require.Zero(t, cl.State.outboundQty)
		require.False(t, cl.State.writing)
		require.Nil(t, cl.State.pending)
	})
}

func TestOnDemandDisconnectDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := onDemandServer()
		s.Options.OnDemandWriteTimeout = 5 * time.Second
		a, b := net.Pipe()
		defer b.Close()
		cl := s.NewClient(a, "test", "test", false)
		defer cl.Stop(nil)
		cl.Properties.ProtocolVersion = 5
		start := time.Now()
		require.ErrorIs(t, s.DisconnectClient(cl, packets.ErrKeepAliveTimeout), packets.ErrKeepAliveTimeout)
		require.Equal(t, time.Second, time.Since(start))
		require.ErrorIs(t, cl.StopCause(), packets.ErrKeepAliveTimeout)
	})
}

type pausedDisconnect struct {
	HookBase
	entered, resume chan struct{}
}

func (*pausedDisconnect) Provides(code byte) bool { return code == OnPacketSent }

func (h *pausedDisconnect) OnPacketSent(_ *Client, pk packets.Packet, _ []byte) {
	if pk.FixedHeader.Type == packets.Disconnect {
		close(h.entered)
		<-h.resume
	}
}

func TestOnDemandDisconnectLast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := onDemandServer()
		h := &pausedDisconnect{entered: make(chan struct{}), resume: make(chan struct{})}
		require.NoError(t, s.AddHook(h, nil))
		a, b := net.Pipe()
		defer b.Close()
		socket := &deadlineSocket{Conn: a}
		cl := s.NewClient(socket, "test", "test", false)
		defer cl.Stop(nil)
		cl.Properties.ProtocolVersion = 5
		done := make(chan error, 1)
		go func() { done <- s.DisconnectClient(cl, packets.ErrSessionTakenOver) }()
		<-h.entered
		control := cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingresp}})
		_, publish := s.PublishToClient(cl, packets.Subscription{}, directPublish("late"))
		synctest.Wait()
		if control != nil {
			cl.Stop(control)
		}
		close(h.resume)
		require.ErrorIs(t, <-done, packets.ErrSessionTakenOver)
		cl.State.writers.Wait()
		require.ErrorIs(t, control, ErrConnectionClosed)
		require.ErrorIs(t, publish, packets.CodeDisconnect)
		require.ErrorIs(t, cl.StopCause(), packets.ErrSessionTakenOver)
		require.Equal(t, 1, socket.writes)
	})
}

type pausedAdmission struct {
	HookBase
	entered, resume chan struct{}
}

func (*pausedAdmission) Provides(code byte) bool { return code == OnQosPublish }

func (h *pausedAdmission) OnQosPublish(*Client, packets.Packet, int64, int) {
	close(h.entered)
	<-h.resume
}

func TestOnDemandDisconnectWhileWriting(t *testing.T) {
	t.Parallel()
	s := onDemandServer()
	s.Options.OnDemandWriteTimeout = 5 * time.Second
	h := &pausedAdmission{entered: make(chan struct{}), resume: make(chan struct{})}
	require.NoError(t, s.AddHook(h, nil))
	a, b := net.Pipe()
	defer b.Close()
	socket := &blockedWriteConn{Conn: a, started: make(chan struct{}, 1)}
	cl := s.NewClient(socket, "test", "test", false)
	defer cl.Stop(nil)
	cl.Properties.ProtocolVersion = 5
	_, err := s.PublishToClient(cl, packets.Subscription{}, directPublish("blocked"))
	require.NoError(t, err)
	select {
	case <-socket.started:
	case <-time.After(3 * time.Second):
		t.Fatal("写者未开始网络写")
	}
	// 第二条报文已登记在途但未入队。断开计时器应能中止占用网络写锁的慢写。
	resume := sync.OnceFunc(func() { close(h.resume) })
	defer resume()
	admitted := make(chan error, 1)
	var released atomic.Int32
	go func() {
		_, err := s.PublishOwnedToClient(cl, packets.Subscription{Qos: 1}, directPublish("pending"), func() { released.Add(1) })
		admitted <- err
	}()
	select {
	case <-h.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("未进入投递钩子")
	}
	require.NoError(t, b.SetWriteDeadline(time.Now().Add(3*time.Second)))
	done := make(chan error, 1)
	go func() { done <- s.DisconnectClient(cl, packets.ErrSessionTakenOver) }()
	_, err = b.Write([]byte{0})
	resume()
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.NoError(t, <-admitted)
	require.ErrorIs(t, <-done, packets.ErrSessionTakenOver)
	cl.State.writers.Wait()
	require.ErrorIs(t, cl.StopCause(), packets.ErrSessionTakenOver)
	require.Zero(t, cl.State.outboundQty)
	require.Zero(t, cl.State.Inflight.Len())
	require.Equal(t, int32(1), released.Load())
}

type countedWriter struct {
	net.Conn
	sent    sync.WaitGroup
	written atomic.Int64
}

func (c *countedWriter) Write(p []byte) (int, error) {
	c.written.Add(int64(len(p)))
	c.sent.Done()
	return len(p), nil
}

func (c *countedWriter) SetWriteDeadline(time.Time) error { return nil }

// 一千余台设备每轮各收一条系统应答，下一轮从同一批设备继续。
func BenchmarkReplyWriter(b *testing.B) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{{"permanent", 0}, {"demand", 5 * time.Second}} {
		b.Run(tc.name, func(b *testing.B) {
			s := newServer()
			s.Options.ClientNetWriteBufferSize = 1
			s.Options.Capabilities.MaximumClientWritesPending = 64
			s.Options.OnDemandWriteTimeout = tc.timeout
			a, peer := net.Pipe()
			defer peer.Close()
			conn := &countedWriter{Conn: a}
			var writers sync.WaitGroup
			clients := make([]*Client, 1024)
			for i := range clients {
				cl := s.NewClient(conn, "test", "test", false)
				clients[i] = cl
				if tc.timeout == 0 {
					writers.Add(1)
					go func() { defer writers.Done(); cl.WriteLoop() }()
				}
			}
			p := directPublish("")
			p.Payload = make([]byte, 256)
			p.FixedHeader.Qos = 0
			p.ProtocolVersion = 4
			var wire bytes.Buffer
			require.NoError(b, p.PublishEncode(&wire))
			size := int64(wire.Len() * len(clients))
			b.SetBytes(size)
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				conn.sent.Add(len(clients))
				for _, cl := range clients {
					if _, err := s.PublishToClient(cl, packets.Subscription{}, p); err != nil {
						b.Fatal(err)
					}
				}
				conn.sent.Wait()
			}
			b.StopTimer()
			for _, cl := range clients {
				cl.Stop(nil)
				cl.State.writers.Wait()
			}
			writers.Wait()
			require.Equal(b, int64(b.N)*size, conn.written.Load())
		})
	}
}
