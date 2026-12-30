// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2023 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package mqtt

import (
	"sort"
	"sync"
	"sync/atomic"

	"github.com/mochi-mqtt/server/v2/packets"
)

// Inflight is a map of InflightMessage keyed on packet id.
type Inflight struct {
	sync.RWMutex
	internal            map[uint16]packets.Packet // internal contains the inflight packets
	receiveQuota        int32                     // remaining inbound qos quota for flow control
	sendQuota           int32                     // remaining outbound qos quota for flow control
	maximumReceiveQuota int32                     // maximum allowed receive quota
	maximumSendQuota    int32                     // maximum allowed send quota
}

// NewInflights returns a new instance of an Inflight packets map.
func NewInflights() *Inflight {
	return &Inflight{
		internal: map[uint16]packets.Packet{},
	}
}

// Set adds or updates an inflight packet by packet id.
func (i *Inflight) Set(m packets.Packet) bool {
	i.Lock()
	if i.internal == nil {
		i.internal = make(map[uint16]packets.Packet)
	}
	old, ok := i.internal[m.PacketID]
	m.OutboundLease.Retain()
	i.internal[m.PacketID] = m
	i.Unlock()
	old.OutboundLease.Release()
	return !ok
}

// Get returns an inflight packet by packet id.
func (i *Inflight) Get(id uint16) (packets.Packet, bool) {
	i.RLock()
	defer i.RUnlock()

	if m, ok := i.internal[id]; ok {
		return m, true
	}

	return packets.Packet{}, false
}

// Len returns the size of the inflight messages map.
func (i *Inflight) Len() int {
	i.RLock()
	defer i.RUnlock()
	return len(i.internal)
}

// Clone returns a new instance of Inflight with the same message data.
// This is used when transferring inflights from a taken-over session.
func (i *Inflight) Clone() *Inflight {
	i.RLock()
	defer i.RUnlock()
	if i.internal == nil {
		return &Inflight{}
	}
	c := NewInflights()
	for k, v := range i.internal {
		v.OutboundLease.Retain()
		c.internal[k] = v
	}
	return c
}

// GetAll returns all the inflight messages.
func (i *Inflight) GetAll(immediate bool) []packets.Packet {
	i.RLock()
	defer i.RUnlock()

	m := []packets.Packet{}
	if len(i.internal) == 0 {
		return m
	}
	for _, v := range i.internal {
		if !immediate || (immediate && v.Expiry < 0) {
			m = append(m, v)
		}
	}

	sort.Slice(m, func(i, j int) bool {
		return uint16(m[i].Created) < uint16(m[j].Created)
	})

	return m
}

// NextImmediate returns the next inflight packet which is indicated to be sent immediately.
// This typically occurs when the quota has been exhausted, and we need to wait until new quota
// is free to continue sending.
func (i *Inflight) NextImmediate() (packets.Packet, bool) {
	i.RLock()
	defer i.RUnlock()
	return i.firstPending()
}

// firstPending 的调用者须持有读锁或写锁。避免递归获取读锁与等待写入的协程互锁。
func (i *Inflight) firstPending() (packets.Packet, bool) {
	var next packets.Packet
	found := false
	for _, pk := range i.internal {
		if pk.Expiry >= 0 {
			continue
		}
		if !found || pk.Created < next.Created || (pk.Created == next.Created && pk.PacketID < next.PacketID) {
			next, found = pk, true
		}
	}
	return next, found
}

// claimPending 占用一个发送名额，将暂存的报文改为等待设备确认。第一次投递不带 DUP 标记。
func (i *Inflight) claimPending() (packets.Packet, bool) {
	i.Lock()
	defer i.Unlock()
	next, ok := i.firstPending()
	if !ok || !i.tryReserveSendQuota() {
		return packets.Packet{}, false
	}
	next.Expiry = 0
	next.FixedHeader.Dup = false
	i.internal[next.PacketID] = next
	return next, true
}

// WithdrawPending 仅撤回尚未开始写出的暂存报文。已取走的报文必须继续等待设备确认。
func (i *Inflight) WithdrawPending(id uint16) bool {
	i.Lock()
	pk, ok := i.internal[id]
	if !ok || pk.Expiry >= 0 {
		i.Unlock()
		return false
	}
	delete(i.internal, id)
	i.Unlock()
	pk.OutboundLease.Release()
	return true
}

// Delete removes an in-flight message from the map. Returns true if the message existed.
func (i *Inflight) Delete(id uint16) bool {
	i.Lock()
	pk, ok := i.internal[id]
	delete(i.internal, id)
	i.Unlock()
	pk.OutboundLease.Release()
	return ok
}

// TakeRecieveQuota reduces the receive quota by 1.
func (i *Inflight) DecreaseReceiveQuota() {
	if atomic.LoadInt32(&i.receiveQuota) > 0 {
		atomic.AddInt32(&i.receiveQuota, -1)
	}
}

// TakeRecieveQuota increases the receive quota by 1.
func (i *Inflight) IncreaseReceiveQuota() {
	if atomic.LoadInt32(&i.receiveQuota) < atomic.LoadInt32(&i.maximumReceiveQuota) {
		atomic.AddInt32(&i.receiveQuota, 1)
	}
}

// ResetReceiveQuota resets the receive quota to the maximum allowed value.
func (i *Inflight) ResetReceiveQuota(n int32) {
	atomic.StoreInt32(&i.receiveQuota, n)
	atomic.StoreInt32(&i.maximumReceiveQuota, n)
}

// DecreaseSendQuota reduces the send quota by 1.
func (i *Inflight) DecreaseSendQuota() {
	i.tryReserveSendQuota()
}

// tryReserveSendQuota 与暂存报文写出和实时投递共享名额，零上限沿用上游的不限语义。
func (i *Inflight) tryReserveSendQuota() bool {
	for {
		quota := atomic.LoadInt32(&i.sendQuota)
		if quota <= 0 {
			return atomic.LoadInt32(&i.maximumSendQuota) == 0
		}
		if atomic.CompareAndSwapInt32(&i.sendQuota, quota, quota-1) {
			return true
		}
	}
}

// IncreaseSendQuota increases the send quota by 1.
func (i *Inflight) IncreaseSendQuota() {
	for {
		quota := atomic.LoadInt32(&i.sendQuota)
		if quota >= atomic.LoadInt32(&i.maximumSendQuota) || atomic.CompareAndSwapInt32(&i.sendQuota, quota, quota+1) {
			return
		}
	}
}

// ResetSendQuota resets the send quota to the maximum allowed value.
func (i *Inflight) ResetSendQuota(n int32) {
	atomic.StoreInt32(&i.sendQuota, n)
	atomic.StoreInt32(&i.maximumSendQuota, n)
}
