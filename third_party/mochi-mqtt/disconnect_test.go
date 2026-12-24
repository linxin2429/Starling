// SPDX-License-Identifier: MIT

package mqtt

import (
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

func TestReadClientDisconnectReason(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header []byte
		want   packets.Code
	}{
		{"超出协商大小", []byte{packets.Publish << 4, 127}, packets.ErrPacketTooLarge},
		{"等待固定头超时", nil, packets.ErrKeepAliveTimeout},
		{"等待报文体超时", []byte{packets.Publish << 4, 5}, packets.ErrKeepAliveTimeout},
	} {
		tc := tc // 上游使用 Go 1.21 的循环变量语义。
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newServer()
			s.Options.Capabilities.MaximumPacketSize = 64
			r, w := net.Pipe()
			defer r.Close()
			defer w.Close()
			require.NoError(t, r.SetDeadline(time.Now().Add(5*time.Second)))
			cl := s.NewClient(w, "test", "client", false)
			cl.Properties.ProtocolVersion = 5
			cl.Properties.Props.RequestProblemInfoFlag = true
			cl.State.Keepalive = 1
			// 即使有其他 PUBLISH 在排队，断开包也要立即刷出。
			cl.State.outbound <- new(packets.Packet)
			done := make(chan error, 1)
			go func() { done <- s.readClient(cl) }()
			if len(tc.header) > 0 {
				_, err := r.Write(tc.header)
				require.NoError(t, err)
			}
			buf, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, []byte{packets.Disconnect << 4, 2, tc.want.Code, 0}, buf)
			require.ErrorIs(t, <-done, tc.want)
			require.ErrorIs(t, cl.StopCause(), tc.want)
		})
	}
}

type timeoutWriteConn struct {
	net.Conn
	writes int
}

func (c *timeoutWriteConn) Write([]byte) (int, error) {
	c.writes++
	return 0, &net.OpError{Op: "write", Net: "pipe", Err: os.ErrDeadlineExceeded}
}

// 已收到 PINGREQ 时写出 PINGRESP 超时属于写失败。此时不得再尝试发送 0x8D。
func TestReadClientWriteTimeout(t *testing.T) {
	t.Parallel()
	s := newServer()
	r, w := net.Pipe()
	defer r.Close()
	defer w.Close()
	require.NoError(t, r.SetDeadline(time.Now().Add(5*time.Second)))
	conn := &timeoutWriteConn{Conn: w}
	cl := s.NewClient(conn, "test", "client", false)
	cl.Properties.ProtocolVersion = 5
	cl.State.Keepalive = 1
	done := make(chan error, 1)
	go func() { done <- s.readClient(cl) }()
	_, err := r.Write([]byte{packets.Pingreq << 4, 0})
	require.NoError(t, err)
	require.ErrorIs(t, <-done, os.ErrDeadlineExceeded)
	require.Equal(t, 1, conn.writes)
}

type blockedWriteConn struct {
	net.Conn
	started chan struct{}
}

func (c *blockedWriteConn) Write(p []byte) (int, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	return c.Conn.Write(p)
}

func TestDisconnectWhileWriteBlocked(t *testing.T) {
	t.Parallel()
	s := newServer()
	r, w := net.Pipe()
	defer r.Close()
	defer w.Close()
	conn := &blockedWriteConn{Conn: w, started: make(chan struct{}, 1)}
	cl := s.NewClient(conn, "test", "client", false)
	cl.Properties.ProtocolVersion = 5
	wrote := make(chan error, 1)
	go func() {
		wrote <- cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingresp}})
	}()
	select {
	case <-conn.started:
	case <-time.After(4 * time.Second):
		t.Fatal("未进入网络写操作")
	}
	done := make(chan error, 1)
	go func() { done <- s.DisconnectClient(cl, packets.ErrSessionTakenOver) }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, packets.ErrSessionTakenOver)
	case <-time.After(4 * time.Second):
		t.Fatal("断开计时器未中止阻塞的写操作")
	}
	require.Error(t, <-wrote)
	require.True(t, cl.Closed())
	require.ErrorIs(t, cl.StopCause(), packets.ErrSessionTakenOver)
}

func TestDisconnectProtocolVersion(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version byte
		want    []byte
	}{
		{"MQTT 3.1.1", 4, nil},
		{"MQTT 5", 5, []byte{packets.Disconnect << 4, 2, packets.ErrReceiveMaximum.Code, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newServer()
			r, w := net.Pipe()
			defer r.Close()
			defer w.Close()
			conn := &recordingConn{Conn: w}
			cl := s.NewClient(conn, "test", "client", false)
			cl.Properties.ProtocolVersion = tc.version
			cl.Properties.Props.RequestProblemInfoFlag = true
			cl.State.Inflight.ResetReceiveQuota(0)
			err := s.receivePacket(cl, *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1).Packet)
			require.ErrorIs(t, err, packets.ErrReceiveMaximum)
			require.True(t, cl.Closed())
			require.ErrorIs(t, cl.StopCause(), packets.ErrReceiveMaximum)
			require.Equal(t, tc.want, conn.sent.Bytes())
		})
	}
}
