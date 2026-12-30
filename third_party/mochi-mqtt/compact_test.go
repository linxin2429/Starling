// SPDX-License-Identifier: MIT

package mqtt

import (
	"sync"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

func compactConnect() packets.Packet {
	return packets.Packet{
		ProtocolVersion: 5,
		Connect:         packets.ConnectParams{ClientIdentifier: "device", Keepalive: 60},
		Properties:      packets.Properties{ReceiveMaximum: 8, TopicAliasMaximum: 1},
	}
}

func TestOnDemandEmptyMaps(t *testing.T) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	s.Options.Capabilities.TopicAliasMaximum = 2
	cl := s.NewClient(nil, "tcp", "device", false)
	defer cl.Stop(nil)
	require.Nil(t, cl.State.TopicAliases.Outbound.internal)
	cl.ParseConnect("tcp", compactConnect())

	for _, inflight := range []*Inflight{cl.State.Inflight, cl.State.Inbound} {
		require.Zero(t, inflight.Len())
		require.Empty(t, inflight.GetAll(false))
		clone := inflight.Clone()
		require.Zero(t, clone.Len())
		require.Nil(t, clone.internal)
		require.True(t, clone.Set(packets.Packet{PacketID: 1}))
		_, ok := inflight.claimPending()
		require.False(t, ok)
		require.False(t, inflight.WithdrawPending(1))
		require.False(t, inflight.Delete(1))
		require.Nil(t, inflight.internal)
	}
	require.Nil(t, cl.State.Subscriptions.internal)
	in, out := cl.State.TopicAliases.Inbound, cl.State.TopicAliases.Outbound
	require.Nil(t, in.internal)
	require.Nil(t, out.internal)
	require.Equal(t, "a", in.Set(1, "a"))
	require.Equal(t, "a", in.Set(1, ""))
	id, exists := out.Set("a")
	require.Equal(t, uint16(1), id)
	require.False(t, exists)
	id, exists = out.Set("b")
	require.Zero(t, id)
	require.False(t, exists)

	pk := compactConnect()
	pk.Properties.TopicAliasMaximum = 0
	cl.ParseConnect("tcp", pk)
	id, exists = cl.State.TopicAliases.Outbound.Set("a")
	require.Zero(t, id)
	require.False(t, exists)
	require.Nil(t, cl.State.TopicAliases.Outbound.internal)
	id, exists = out.Set("a")
	require.Equal(t, uint16(1), id)
	require.True(t, exists)
}

func TestOnDemandConcurrentFirstInflight(t *testing.T) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	cl := s.NewClient(nil, "tcp", "device", false)
	defer cl.Stop(nil)
	cl.ParseConnect("tcp", compactConnect())
	const count = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 1; i <= count; i++ {
		wg.Add(1)
		go func(id uint16) {
			defer wg.Done()
			<-start
			cl.State.Inflight.Set(packets.Packet{PacketID: id, TopicName: "out"})
			cl.State.Inbound.Set(packets.Packet{PacketID: id, TopicName: "in"})
		}(uint16(i))
	}
	close(start)
	wg.Wait()
	require.Equal(t, count, cl.State.Inflight.Len())
	require.Equal(t, count, cl.State.Inbound.Len())
	out, ok := cl.State.Inflight.Get(1)
	require.True(t, ok)
	require.Equal(t, "out", out.TopicName)
	in, ok := cl.State.Inbound.Get(1)
	require.True(t, ok)
	require.Equal(t, "in", in.TopicName)
}

// 只计按需模式客户端的构造、CONNECT 状态设置与关闭，不含网络和报文解码。
func BenchmarkOnDemandClientState(b *testing.B) {
	s := newServer()
	s.Options.OnDemandWriteTimeout = time.Second
	pk := compactConnect()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cl := s.NewClient(nil, "tcp", "device", false)
		cl.ParseConnect("tcp", pk)
		cl.Stop(nil)
	}
}
