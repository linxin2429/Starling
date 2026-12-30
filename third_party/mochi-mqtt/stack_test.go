// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

// 只比较同一运行时下的栈增量。反复 GC 让握手、心跳处理扩张过的栈有机会收缩。
// 每种写入模式单独启动进程并使用 -benchtime=1x，避免前一轮的空闲栈影响基线。
func idleStackBytes() int64 {
	for i := 0; i < 6; i++ {
		runtime.GC()
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.StackInuse)
}

func BenchmarkIdleSessionStacks(b *testing.B) {
	benchmarkIdleSessionStacks(b, 0)
}

func BenchmarkIdleSessionStacksOnDemand(b *testing.B) {
	benchmarkIdleSessionStacks(b, 5*time.Second)
}

func benchmarkIdleSessionStacks(b *testing.B, timeout time.Duration) {
	const sessions = 4096
	for round := 0; round < b.N; round++ {
		s := newServer()
		s.Options.Capabilities.MaximumClientWritesPending = 64
		s.Options.OnDemandWriteTimeout = timeout
		before := idleStackBytes()
		measureSessionStacks(b, s, sessions, before)
		require.NoError(b, s.Close())
	}
}

func measureSessionStacks(b *testing.B, s *Server, sessions int, before int64) {
	var wg sync.WaitGroup
	clients := make([]net.Conn, 0, sessions)
	defer func() {
		for _, c := range clients {
			c.Close()
		}
		wg.Wait()
		require.Zero(b, atomic.LoadInt64(&s.Info.ClientsConnected))
	}()

	for i := 0; i < sessions; i++ {
		server, client := net.Pipe()
		clients = append(clients, client)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.EstablishConnection("tcp", server); err != io.EOF {
				b.Errorf("EstablishConnection: %v", err)
			}
		}()
		pk := packets.Packet{
			FixedHeader:     packets.FixedHeader{Type: packets.Connect},
			ProtocolVersion: 5,
			Connect: packets.ConnectParams{
				ProtocolName: []byte("MQTT"), ClientIdentifier: strconv.Itoa(i), Clean: true, Keepalive: 1200,
			},
		}
		var wire bytes.Buffer
		require.NoError(b, pk.ConnectEncode(&wire))
		wire.Write([]byte{packets.Pingreq << 4, 0})
		require.NoError(b, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := client.Write(wire.Bytes())
		require.NoError(b, err)
		var ack [7]byte
		_, err = io.ReadFull(client, ack[:])
		require.NoError(b, err)
		require.Equal(b, [7]byte{packets.Connack << 4, 3, 0, 0, 0, packets.Pingresp << 4, 0}, ack)
	}
	require.Equal(b, int64(sessions), atomic.LoadInt64(&s.Info.ClientsConnected))
	b.ReportMetric(float64(idleStackBytes()-before)/float64(sessions), "stack-B/conn")
}

type countedReaderConn struct {
	net.Conn
	reads int
}

func (c *countedReaderConn) Read(p []byte) (int, error) {
	c.reads++
	return c.Conn.Read(p)
}

// 每帧单独写入，模拟设备稀疏上报，统计缓冲区不足导致的额外读取。
func BenchmarkPublishReadBuffer(b *testing.B) {
	topic := "/sys/a1B2c3D4e5F/dev-0001/thing/event/property/post"
	for _, frame := range []struct {
		payload int
		topic   string
	}{
		{256, topic}, {600, topic}, {1024, topic}, {1024, "/" + strings.Repeat("a", 255)},
		{1500, topic}, {8192, topic}, {65536, topic},
	} {
		for _, size := range []int{2048, 1408, 1024, 512} {
			b.Run(fmt.Sprintf("payload=%d/topic=%d/buffer=%d", frame.payload, len(frame.topic), size), func(b *testing.B) {
				benchmarkPublishReadBuffer(b, frame.topic, frame.payload, size)
			})
		}
	}
}

func benchmarkPublishReadBuffer(b *testing.B, topic string, payload, size int) {
	s := newServer()
	defer s.Close()
	s.Options.ClientNetReadBufferSize = size
	server, client := net.Pipe()
	c := &countedReaderConn{Conn: server}
	cl := s.NewClient(c, "tcp", "device", false)
	cl.Properties.ProtocolVersion = 5
	pk := packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Publish, Qos: 1},
		ProtocolVersion: 5, PacketID: 1,
		TopicName: topic, Payload: bytes.Repeat([]byte{42}, payload),
	}
	var wire bytes.Buffer
	require.NoError(b, pk.PublishEncode(&wire))
	done := make(chan error, 1)
	b.SetBytes(int64(wire.Len()))
	b.ResetTimer()
	go func() {
		defer client.Close()
		for i := 0; i < b.N; i++ {
			if _, err := client.Write(wire.Bytes()); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	var received int
	err := cl.Read(func(_ *Client, p packets.Packet) error {
		if !bytes.Equal(p.Payload, pk.Payload) || p.TopicName != pk.TopicName {
			return fmt.Errorf("invalid PUBLISH")
		}
		received++
		return nil
	})
	b.StopTimer()
	cl.Stop(nil)
	require.NoError(b, <-done)
	require.ErrorIs(b, err, io.EOF)
	require.Equal(b, b.N, received)
	b.ReportMetric(float64(c.reads-1)/float64(received), "reads/frame")
}
