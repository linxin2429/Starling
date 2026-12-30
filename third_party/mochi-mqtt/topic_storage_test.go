// SPDX-License-Identifier: MIT

package mqtt

import (
	"runtime"
	"strconv"
	"testing"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

func TestParticlesSingleChild(t *testing.T) {
	var children particles
	first := newParticle("", nil)
	children.add(first)
	snapshot := children.getAll()
	replacement := newParticle("", nil)
	children.add(replacement)
	children.delete("other")
	require.Nil(t, children.internal)
	require.Equal(t, 1, children.len())
	require.Nil(t, children.get("other"))
	require.Same(t, replacement, children.get(""))
	require.Same(t, first, snapshot[""])

	other := newParticle("other", nil)
	children.add(other)
	require.Len(t, snapshot, 1)
	require.Equal(t, 2, children.len())
	require.Same(t, replacement, children.get(""))
	require.Same(t, other, children.get("other"))
	children.delete("")
	require.Nil(t, children.get(""))
	require.Same(t, other, children.get("other"))
}

func TestSubscriptionsSingleEntry(t *testing.T) {
	var subscriptions Subscriptions
	sub := packets.Subscription{Filter: "a", Qos: 1}
	subscriptions.Add("client", sub)
	snapshot := subscriptions.GetAll()
	sub.Qos = 2
	subscriptions.Add("client", sub)
	subscriptions.Delete("other")
	require.Nil(t, subscriptions.internal)
	require.Equal(t, 1, subscriptions.Len())
	_, found := subscriptions.Get("other")
	require.False(t, found)
	id, only, ok := subscriptions.GetOnly()
	require.True(t, ok)
	require.Equal(t, "client", id)
	require.Equal(t, sub, only)
	require.Equal(t, byte(1), snapshot[id].Qos)

	other := packets.Subscription{Filter: "b"}
	subscriptions.Add("other", other)
	require.Len(t, snapshot, 1)
	require.Equal(t, 2, subscriptions.Len())
	require.Equal(t, map[string]packets.Subscription{id: sub, "other": other}, subscriptions.GetAll())
	_, _, ok = subscriptions.GetOnly()
	require.False(t, ok)
	subscriptions.Delete(id)
	id, only, ok = subscriptions.GetOnly()
	require.True(t, ok)
	require.Equal(t, "other", id)
	require.Equal(t, other, only)
}

func TestTopicStorageBranchAndTrim(t *testing.T) {
	index := NewTopicsIndex()
	sub := packets.Subscription{Filter: "a//one"}
	shared := packets.Subscription{Filter: "$share/group/a/+/one"}
	inline := InlineSubscription{Subscription: packets.Subscription{Filter: "a//one", Identifier: 1}}
	require.True(t, index.Subscribe("client", sub))
	require.True(t, index.InlineSubscribe(inline))
	require.True(t, index.Subscribe("shared", shared))

	matches := index.Subscribers(sub.Filter)
	require.Contains(t, matches.Subscriptions, "client")
	require.Contains(t, matches.InlineSubscriptions, 1)
	require.Contains(t, matches.Shared[shared.Filter], "shared")
	require.True(t, index.Unsubscribe(sub.Filter, "client"))
	matches = index.Subscribers(sub.Filter)
	require.Empty(t, matches.Subscriptions)
	require.Contains(t, matches.InlineSubscriptions, 1)
	require.True(t, index.InlineUnsubscribe(1, sub.Filter))
	require.Nil(t, index.seek(sub.Filter, 0))
	require.Contains(t, index.Subscribers(sub.Filter).Shared[shared.Filter], "shared")
	require.True(t, index.Unsubscribe(shared.Filter, "shared"))
	require.Zero(t, index.root.particles.len())
}

// 每台设备订阅独立的应答主题。按批重建索引，测量每条订阅的成本。
func BenchmarkDeviceSubscriptionTree(b *testing.B) {
	const batch = 4096
	clients := make([]string, batch)
	subs := make([]packets.Subscription, batch)
	for i := range clients {
		clients[i] = "device" + strconv.Itoa(i)
		subs[i].Filter = "/sys/Star1234/" + clients[i] + "/thing/property/post_reply"
	}
	b.ReportAllocs()
	b.ResetTimer()
	var index *TopicsIndex
	for i := 0; i < b.N; i++ {
		j := i % batch
		if j == 0 {
			index = NewTopicsIndex()
		}
		if !index.Subscribe(clients[j], subs[j]) {
			b.Fatal("设备应答订阅重复")
		}
	}
	runtime.KeepAlive(index)
}
