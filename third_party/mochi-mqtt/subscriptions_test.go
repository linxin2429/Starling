// SPDX-License-Identifier: MIT

package mqtt

import (
	"runtime"
	"testing"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

func TestParticleLazyMaps(t *testing.T) {
	p := newParticle("a", nil)
	require.Nil(t, p.particles.internal)
	require.Nil(t, p.subscriptions.internal)
	require.Nil(t, p.inlineSubscriptions.internal)
	require.Nil(t, p.shared.internal)

	p.particles.delete("b")
	p.subscriptions.Delete("device")
	p.shared.Delete("group", "device")
	p.inlineSubscriptions.Delete(1)
	require.Empty(t, p.particles.getAll())
	require.Empty(t, p.subscriptions.GetAll())
	require.Empty(t, p.shared.GetAll())
	require.Empty(t, p.inlineSubscriptions.GetAll())

	sub := packets.Subscription{Filter: "a", Identifier: 1}
	p.subscriptions.Add("device", sub)
	require.Nil(t, p.particles.internal)
	require.Nil(t, p.inlineSubscriptions.internal)
	require.Nil(t, p.shared.internal)
	p.particles.add(newParticle("b", p))
	p.shared.Add("group", "device", sub)
	p.inlineSubscriptions.Add(InlineSubscription{Subscription: sub})
	require.Same(t, p, p.particles.get("b").parent)
	require.Equal(t, sub, p.subscriptions.GetAll()["device"])
	require.Equal(t, sub, p.shared.GetAll()["group"]["device"])
	require.Equal(t, sub, p.inlineSubscriptions.GetAll()[1].Subscription)
}

func TestSubscriptionsOnlySnapshot(t *testing.T) {
	s := NewSubscriptions()
	noSingle := func() {
		t.Helper()
		id, sub, ok := s.GetOnly()
		require.False(t, ok)
		require.Empty(t, id)
		require.Zero(t, sub)
	}
	noSingle()
	src := packets.Subscription{Filter: "a", Qos: 1, Identifiers: map[string]int{"a": 1}}
	s.Add("device", src)
	src.Qos = 2
	src.Identifiers["a"] = 7 // 与上游保持一致，嵌套字段沿用浅拷贝。
	id, only, ok := s.GetOnly()
	require.True(t, ok)
	require.Equal(t, "device", id)
	require.Equal(t, byte(1), only.Qos)
	require.Equal(t, 7, only.Identifiers["a"])
	one, ok := s.Get(id)
	require.True(t, ok)
	all := s.GetAll()
	s.Add(id, src)
	require.Equal(t, only, one)
	require.Equal(t, only, all[id])
	_, next, ok := s.GetOnly()
	require.True(t, ok)
	require.Equal(t, src, next)

	s.Add("other", packets.Subscription{Filter: "b"})
	noSingle()
	s.Delete(id)
	_, ok = s.Get(id)
	require.False(t, ok)
	id, next, ok = s.GetOnly()
	require.True(t, ok)
	require.Equal(t, "other", id)
	require.Equal(t, "b", next.Filter)
	s.Delete(id)
	noSingle()
}

func TestSubscriptionsConcurrentSnapshot(t *testing.T) {
	p := newParticle("a", nil)
	child := newParticle("b", p)
	s := p.subscriptions
	start, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		<-start
		for i := 0; i < 1000; i++ {
			sub := packets.Subscription{Filter: "a", Identifier: i, Qos: byte(i % 3)}
			s.Add("device", sub)
			s.Add("other", sub)
			s.Delete("other")
			p.shared.Add("group", "device", sub)
			p.inlineSubscriptions.Add(InlineSubscription{Subscription: packets.Subscription{Identifier: 1}})
			p.particles.add(child)
		}
	}()
	check := func(id string, sub packets.Subscription) {
		if id != "device" || sub.Filter != "a" || sub.Qos != byte(sub.Identifier%3) {
			t.Errorf("订阅快照不一致，id=%s sub=%+v", id, sub)
		}
	}
	close(start)
	for i := 0; i < 1000; i++ {
		if id, sub, ok := s.GetOnly(); ok {
			check(id, sub)
		}
		if sub, ok := s.Get("device"); ok {
			check("device", sub)
		}
		if sub, ok := s.GetAll()["device"]; ok {
			check("device", sub)
		}
		p.shared.Get("group", "device")
		p.inlineSubscriptions.Get(1)
		p.particles.get("b")
	}
	<-done
	id, sub, ok := s.GetOnly()
	require.True(t, ok)
	check(id, sub)
	require.Equal(t, 999, sub.Identifier)
}

// 每台设备各有一个客户端订阅表和一个独立叶节点，保留最近一批，避免栈上分配。
func BenchmarkSubscriptionPair(b *testing.B) {
	const batch = 1024
	clients := make([]*Subscriptions, batch)
	leaves := make([]*particle, batch)
	sub := packets.Subscription{Filter: "/sys/product/device/thing/service/+", Qos: 1}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		j := i % batch
		clients[j] = NewSubscriptions()
		clients[j].Add(sub.Filter, sub)
		leaves[j] = newParticle("+", nil)
		leaves[j].subscriptions.Add("device", sub)
	}
	runtime.KeepAlive(clients)
	runtime.KeepAlive(leaves)
}

func BenchmarkSubscriptionGetAll(b *testing.B) {
	s := NewSubscriptions()
	s.Add("device", packets.Subscription{Filter: "a", Qos: 1})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if s.GetAll()["device"].Qos != 1 {
			b.Fatal("未返回订阅")
		}
	}
}

func BenchmarkSubscriptionGetOnly(b *testing.B) {
	s := NewSubscriptions()
	s.Add("device", packets.Subscription{Filter: "a", Qos: 1})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if id, sub, ok := s.GetOnly(); !ok || id != "device" || sub.Qos != 1 {
			b.Fatal("未返回唯一订阅")
		}
	}
}
