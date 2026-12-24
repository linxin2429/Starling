// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"encoding/json"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

type directHook struct {
	HookBase
	published []packets.Packet
	queued    []int
	completed int
}

func (h *directHook) Provides(code byte) bool {
	return code == OnQosPublish || code == OnQosComplete
}

func (h *directHook) OnQosPublish(cl *Client, pk packets.Packet, _ int64, _ int) {
	h.published = append(h.published, pk)
	h.queued = append(h.queued, len(cl.State.outbound))
}

func (h *directHook) OnQosComplete(_ *Client, _ packets.Packet) {
	h.completed++
}

func directClient(t *testing.T, s *Server, id string) *Client {
	t.Helper()
	r, w := net.Pipe()
	t.Cleanup(func() { r.Close(); w.Close() })
	cl := s.NewClient(&recordingConn{Conn: w}, "test", id, false)
	cl.Properties.ProtocolVersion = 5
	cl.State.Inflight.ResetSendQuota(1)
	s.Clients.Add(cl)
	return cl
}

func directPublish(source string) packets.Packet {
	return packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		Origin:      "source-client",
		TopicName:   "test/a",
		SourceID:    source,
		Payload:     []byte("payload"),
	}
}

func TestPublishToClientSource(t *testing.T) {
	s := newServer()
	h := new(directHook)
	require.NoError(t, s.AddHook(h, nil))
	cl := directClient(t, s, "target")
	other := directClient(t, s, "other")
	sub := packets.Subscription{Filter: "test/+", Qos: 1, Identifier: 8}
	require.True(t, s.Topics.Subscribe(other.ID, sub))
	merged := sub.Merge(packets.Subscription{Filter: "test/a", Qos: 0, Identifier: 4})
	pk := directPublish("opaque-command-reference")
	pk.Properties.MessageExpiryInterval = 30
	out, err := s.PublishToClient(cl, merged, pk)
	require.NoError(t, err)
	require.NotZero(t, out.PacketID)
	require.Positive(t, out.Created)
	require.Zero(t, out.Expiry)
	require.Equal(t, uint32(30), out.Properties.MessageExpiryInterval)
	require.Empty(t, cl.ClearExpiredInflights(out.Created+31, 0))
	require.Equal(t, 1, cl.State.Inflight.Len())
	require.Equal(t, []int{4, 8}, out.Properties.SubscriptionIdentifier)
	require.Equal(t, pk.Origin, out.Origin)
	require.Equal(t, pk.SourceID, out.SourceID)
	require.Equal(t, []packets.Packet{out}, h.published)
	require.Equal(t, []int{0}, h.queued, "回调先于写队列")
	require.Empty(t, other.State.outbound)
	require.Len(t, cl.State.outbound, 1)
	require.Equal(t, out, *<-cl.State.outbound)
	require.Zero(t, pk.PacketID)
	require.Empty(t, pk.Properties.SubscriptionIdentifier)
	require.Equal(t, out.SourceID, out.Copy(true).SourceID)
	var wire bytes.Buffer
	require.NoError(t, out.PublishEncode(&wire))
	require.NotContains(t, wire.String(), out.SourceID)
	b, err := json.Marshal(out)
	require.NoError(t, err)
	require.NotContains(t, string(b), out.SourceID)
	ack := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: out.PacketID}
	require.NoError(t, s.processPacket(cl, ack))
	require.NoError(t, s.processPacket(cl, ack))
	require.Equal(t, 1, h.completed)
	require.Equal(t, int32(1), cl.State.Inflight.sendQuota)
	require.Zero(t, s.Info.Inflight)

	downgraded, err := s.PublishToClient(cl, packets.Subscription{Qos: 0}, pk)
	require.NoError(t, err)
	require.Zero(t, downgraded.FixedHeader.Qos)
	require.Zero(t, downgraded.PacketID)
	require.Len(t, h.published, 1)
	require.Zero(t, cl.State.Inflight.Len())
}

func TestPublishToClientRejected(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*Client)
		want    error
	}{
		{"配额", func(cl *Client) { cl.State.Inflight.DecreaseSendQuota() }, packets.ErrQuotaExceeded},
		{"写满", func(cl *Client) { cl.State.outbound <- new(packets.Packet) }, packets.ErrPendingClientWritesExceeded},
		{"关闭", func(cl *Client) { cl.Stop(packets.CodeDisconnect) }, packets.CodeDisconnect},
		{"同源", func(cl *Client) { cl.ID = "source-client" }, packets.ErrNotAuthorized},
		{"ACL", nil, packets.ErrNotAuthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newServer()
			if tc.prepare == nil {
				s = New(&Options{Logger: logger})
			}
			h := new(directHook)
			require.NoError(t, s.AddHook(h, nil))
			s.Options.Capabilities.MaximumClientWritesPending = 1
			cl := directClient(t, s, "target")
			cl.Properties.Props.TopicAliasMaximum = 4
			if tc.prepare != nil {
				tc.prepare(cl)
			}
			quota, queued := cl.State.Inflight.sendQuota, len(cl.State.outbound)
			pk := directPublish("rejected-command")
			out, err := s.PublishToClient(cl, packets.Subscription{Qos: 1, NoLocal: true}, pk)
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, out.PacketID)
			require.Empty(t, h.published)
			require.Len(t, cl.State.outbound, queued)
			require.Zero(t, cl.State.Inflight.Len())
			require.Zero(t, s.Info.Inflight)
			require.Equal(t, quota, cl.State.Inflight.sendQuota)
			if tc.want == packets.ErrPendingClientWritesExceeded || tc.want == packets.ErrQuotaExceeded {
				if queued > 0 {
					<-cl.State.outbound
				}
				cl.State.Inflight.IncreaseSendQuota()
				require.NoError(t, s.processPacket(cl, packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}}))
				require.Empty(t, cl.State.outbound)
				require.Empty(t, h.published)
				next, err := s.PublishToClient(cl, packets.Subscription{Qos: 1}, directPublish("retry"))
				require.NoError(t, err)
				require.Equal(t, pk.TopicName, next.TopicName, "拒绝不能消耗主题别名的首次发送")
				require.Len(t, h.published, 1)
				require.Equal(t, "retry", (<-cl.State.outbound).SourceID)
			}
		})
	}
}

func TestPublishToClientConcurrent(t *testing.T) {
	s := newServer()
	h := new(directHook)
	require.NoError(t, s.AddHook(h, nil))
	cl := directClient(t, s, "target")
	const workers = 32
	done := make(chan error, workers)
	// 慢连接即使占用网络写锁，入队也只受写队列和配额约束。
	cl.Lock()
	defer cl.Unlock()
	for i := 0; i < workers; i++ {
		go func(id int) {
			_, err := s.PublishToClient(cl, packets.Subscription{Qos: 1}, directPublish(strconv.Itoa(id)))
			done <- err
		}(i)
	}
	success := 0
	deadline := time.After(3 * time.Second)
	for i := 0; i < workers; i++ {
		select {
		case err := <-done:
			if err == nil {
				success++
			} else {
				require.ErrorIs(t, err, packets.ErrQuotaExceeded)
			}
		case <-deadline:
			t.Fatal("入队被网络写操作阻塞")
		}
	}
	require.Equal(t, 1, success)
	require.Len(t, cl.State.outbound, 1)
	require.Len(t, h.published, 1)
	require.Equal(t, h.published[0].SourceID, (<-cl.State.outbound).SourceID)
	require.Equal(t, 1, cl.State.Inflight.Len())
	require.Zero(t, cl.State.Inflight.sendQuota)
	_, pending := cl.State.Inflight.NextImmediate()
	require.False(t, pending)
}
