package biz

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestQueueByteAndFrameLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) { o.Queue.Frames = 2; o.Queue.Bytes = 10 })
		s := f.active(t, "ok")
		d := newID()
		f.sub(t, s, "one", Property|Status, d)
		f.sub(t, s, "overlap", Property, d)
		dispatch(s, Property, d, "1")
		dispatch(s, Property, d, "2")
		dispatch(s, Status, d, "3")
		require.Equal(t, uint64(1), s.dropped)
		s.Unsubscribe("ack", "overlap")
		require.Equal(t, "ack", f.control(t, s).RequestID)
		require.Equal(t, "2", string(take(s).msg.Data))
		require.Equal(t, "3", string(take(s).msg.Data))
		loss := f.control(t, s).Loss
		require.Equal(t, Property, loss.Types)
		require.Equal(t, "queue_overflow", loss.Cause)
		dispatch(s, Status, d, "old")
		large := strings.Repeat("z", 11)
		dispatch(s, Property, d, large)
		require.Equal(t, large, string(take(s).msg.Data))
		require.Equal(t, Status, f.control(t, s).Loss.Types)
		require.Zero(t, f.h.queued.Load())
	})
}

func TestTenantIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) {
			o.Queue.TenantBytes = 10
			o.Queue.TotalBytes = 30
			o.Capacity.DeviceSubscriptionsPerTenant = 2
			o.Capacity.DeviceSubscriptions = 4
		})
		f.m.tokens["other"] = identity()
		a := f.active(t, "ok")
		b := f.active(t, "other")
		d := newID()
		f.sub(t, a, "watch", Property, d, newID())
		a.Subscribe("excess", Subscription{ID: "more", Types: Property, Devices: ids(1)})
		require.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(f.control(t, a).Err))
		f.sub(t, b, "watch", Property, d)
		dispatch(b, Property, d, "b-one")
		dispatch(a, Property, d, "123456")
		dispatch(a, Property, d, "789012")
		dispatch(b, Property, d, "b-two")
		require.Equal(t, "789012", string(take(a).msg.Data))
		require.Equal(t, "b-one", string(take(b).msg.Data))
		require.Equal(t, "b-two", string(take(b).msg.Data))
		require.Equal(t, uint64(1), a.dropped)
		require.Zero(t, b.dropped)
		b.Unsubscribe("stop", "watch")
		require.Equal(t, "stop", f.control(t, b).RequestID)
		require.Equal(t, int64(2), f.h.devices.Load())
	})
}

func TestUnreadSubscriptionsBoundedAcrossFiveHundredConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const connections = 500
		const responseBytes = 23 << 10
		f := start(t, func(o *Options) {
			o.Capacity.ConnectionsPerUser = connections
			o.Queue.TenantBytes = connections * responseBytes
			o.Queue.Bytes = responseBytes
		})
		f.m.id.Principal.DataScope = principal.ScopeUnspecified
		f.m.tokens["other"] = identity()
		targets := ids(500)
		payload := make([]byte, responseBytes)
		all := make([]*Session, connections)
		for i := range all {
			s := f.active(t, "ok")
			s.conn.Encode = func(Control) (Frame, error) { return Frame{Event: "subscription", Data: payload}, nil }
			s.Subscribe("requests", Subscription{ID: "watch", Types: Property, Devices: targets})
			all[i] = s
		}
		require.Equal(t, int64(250000), f.h.devices.Load())
		require.Zero(t, f.m.resolves.Load())
		other := f.active(t, "other")
		f.sub(t, other, "watch", Property, targets[0])
		dispatch(other, Property, targets[0], "first")
		for _, s := range all {
			for range 2 {
				s.Subscribe("requests", Subscription{ID: "watch", Types: Property, Devices: targets})
				if s.ending != nil {
					break
				}
			}
			require.NotNil(t, s.ending)
			require.Equal(t, 4429, s.ending.code)
			require.LessOrEqual(t, f.h.queued.Load(), f.h.opts.Queue.TenantBytes+connections*responseBytes)
		}
		dispatch(other, Property, targets[0], "second")
		require.Equal(t, "first", string(take(other).msg.Data))
		require.Equal(t, "second", string(take(other).msg.Data))
	})
}

func TestConnectionAndDeviceAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) {
			o.Capacity.Unauthenticated = 1
			o.Capacity.ConnectionsPerUser = 1
			o.Capacity.ConnectionsPerTenant = 2
			o.Capacity.DevicesPerConnection = 1
			o.Capacity.DeviceSubscriptions = 2
			o.Capacity.SubscriptionsPerConnection = 1
		})
		s := f.open(t, false)
		_, err := f.h.Open(Connection{})
		require.ErrorIs(t, err, ErrUnavailable)
		submit(t, s, "ok")
		require.Equal(t, activeState, f.control(t, s).Session.State)
		s2 := f.open(t, false)
		submit(t, s2, "ok")
		require.Equal(t, 4429, s2.ending.code)
		s2.Release(nil)
		id := f.m.id
		id.UserID = newID()
		f.m.tokens["friend"] = id
		other := f.active(t, "friend")
		s3 := f.open(t, false)
		submit(t, s3, "friend")
		require.Equal(t, 4429, s3.ending.code)
		s.Subscribe("devices", Subscription{ID: "excess", Types: Property, Devices: ids(2)})
		require.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(f.control(t, s).Err))
		d := newID()
		f.sub(t, s, "limited", Property, d)
		s.Subscribe("subs", Subscription{ID: "more", Types: Task})
		require.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(f.control(t, s).Err))
		f.sub(t, other, "limited", Property, d)
		require.False(t, f.h.Ready())
		s.Unsubscribe("stop", "limited")
		require.True(t, f.h.Ready())
	})
}

func TestEncodeOnceAndQueueRing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		d := newID()
		a, b := f.active(t, "ok"), f.active(t, "ok")
		f.sub(t, a, "watch", Property, d)
		f.sub(t, b, "watch", Property, d)
		count := 0
		event := &Update{Kind: Property, Device: d, Received: a.now(), Encode: func() (Frame, error) {
			count++
			return Frame{Event: "property", Data: []byte(strconv.Itoa(count))}, nil
		}}
		hub := a.tenant.Load()
		for range 8 {
			hub.dispatch(event)
		}
		for range 4 {
			require.Same(t, take(a).msg, take(b).msg)
		}
		for range 8 {
			hub.dispatch(event)
		}
		for i := range 12 {
			first := take(a).msg
			require.Same(t, first, take(b).msg)
			require.Equal(t, strconv.Itoa(5+i), string(first.Data))
		}
		require.Equal(t, 16, count)
		event.Device = newID()
		hub.dispatch(event)
		require.Equal(t, 16, count)
		event.Device = d
		event.Encode = func() (Frame, error) { count++; return Frame{}, ErrInternal }
		hub.dispatch(event)
		require.Equal(t, 17, count)
		require.Nil(t, take(a).msg)
	})
}

type transport struct {
	block         bool
	mu            sync.Mutex
	pings, closed int
	frames        []Frame
}

func (w *transport) Write(ctx context.Context, v Frame) error {
	w.mu.Lock()
	w.frames = append(w.frames, v)
	w.mu.Unlock()
	if w.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (w *transport) Ping(context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pings++
	return nil
}
func (w *transport) Close(code int, _ string) { w.mu.Lock(); defer w.mu.Unlock(); w.closed = code }

func TestWriteLoopAndHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) { o.Queue.Frames = 1 })
		s := f.active(t, "ok")
		d := newID()
		f.sub(t, s, "watch", Property, d)
		dispatch(s, Property, d, "one")
		dispatch(s, Property, d, "two")
		w := &transport{}
		var group errgroup.Group
		group.Go(func() error { s.Heartbeats(t.Context(), w); return nil })
		group.Go(func() error { s.WriteLoop(t.Context(), w); return nil })
		tick(60 * time.Second)
		require.Equal(t, int64(1), f.m.deliveries.Load())
		require.Equal(t, int64(1), f.m.losses.Load())
		// pong 总是晚于 ping 到达，关闭时刻以最后一次收到数据为准，不推迟到下一次 ping。
		tick(10 * time.Millisecond)
		s.Received()
		tick(90*time.Second - time.Millisecond)
		select {
		case <-s.Done():
			t.Fatal("迟到的 pong 应该更新时间")
		default:
		}
		tick(time.Millisecond)
		select {
		case <-s.Done():
		default:
			t.Fatal("90 秒没有收到数据应该关闭")
		}
		require.NoError(t, group.Wait())
		require.Equal(t, "heartbeat", s.ending.reason)
		require.Equal(t, 1006, w.closed)
		require.GreaterOrEqual(t, len(w.frames), 6)
		require.Equal(t, "property", w.frames[0].Event)
		require.Equal(t, "dataLoss", w.frames[1].Event)
	})
}

func TestSlowTimerExcludesPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) { o.Queue.Frames = 1 })
		s := f.active(t, "ok")
		d := newID()
		f.sub(t, s, "watch", Property, d)
		dispatch(s, Property, d, "old")
		dispatch(s, Property, d, "new")
		tick(10 * time.Second)
		f.h.UpstreamDown()
		tick(50 * time.Second)
		require.False(t, f.h.Ready())
		require.Equal(t, suspendedState, f.control(t, s).Session.State)
		f.h.UpstreamRestored()
		tick(0)
		require.Equal(t, activeState, f.control(t, s).Session.State)
		require.True(t, f.h.Ready())
		require.NotNil(t, f.control(t, s).Loss)
		tick(15 * time.Second)
		require.Nil(t, take(s).msg)
		require.ErrorIs(t, s.ending.cause, ErrSlow)
		require.Equal(t, 4408, s.ending.code)
	})
}

func TestBlockedWritesInterrupted(t *testing.T) {
	for _, revoked := range []bool{true, false} {
		t.Run(strconv.FormatBool(revoked), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := start(t)
				s := f.active(t, "ok")
				f.sub(t, s, "watch", Task)
				task(s, Replay, "user:another")
				w := &transport{block: true}
				var group errgroup.Group
				group.Go(func() error { s.WriteLoop(t.Context(), w); return nil })
				tick(0)
				started := s.now()
				if revoked {
					id := f.m.id
					f.h.SessionsRevoked(id.TenantID, id.UserID, []uuid.UUID{id.ClientID})
				}
				require.NoError(t, group.Wait())
				if revoked {
					require.LessOrEqual(t, s.now().Sub(started), 2*time.Second)
					require.Equal(t, 1006, w.closed)
					require.ErrorIs(t, s.ending.cause, ErrRevoked)
				} else {
					require.Equal(t, 4408, w.closed)
					require.ErrorIs(t, s.ending.cause, ErrSlow)
				}
			})
		})
	}
}

func TestLossCoalescingAndLinger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		id := f.m.id.TenantID
		f.sub(t, s, "watch", Task)
		started := s.now()
		f.h.TenantOverflow(id)
		tick(time.Second)
		f.sub(t, s, "more", Property, newID())
		f.h.TenantOverflow(id)
		c := f.control(t, s)
		require.Equal(t, started, c.Loss.Start)
		require.Equal(t, Task|Property, c.Loss.Types)
		f.m.dropped.Store(9)
		tick(9 * time.Second)
		require.Equal(t, "upstream_interrupted", f.control(t, s).Loss.Cause)
		f.m.dropped.Store(15)
		tick(10 * time.Second)
		require.NotNil(t, f.control(t, s).Loss)
		require.Equal(t, int64(15), f.m.drops.Load())
		tick(10 * time.Second)
		require.False(t, s.lossReady)
		s.Release(nil)
		tick(29 * time.Second)
		require.Zero(t, f.m.stops.Load())
		s = f.active(t, "ok")
		require.Equal(t, int64(1), f.m.starts.Load())
		s.Disconnected()
		s.Release(nil)
		tick(30 * time.Second)
		require.Equal(t, int64(1), f.m.stops.Load())
	})
}

func TestNoticeTenantRoundRobin(t *testing.T) {
	a, b := newID(), newID()
	n := newNotices()
	for range 100 {
		n.add(&Session{idn: Identity{TenantID: a}})
	}
	peer := &Session{idn: Identity{TenantID: b}}
	n.add(peer)
	n.add(peer)
	require.Equal(t, a, n.next().idn.TenantID)
	require.Same(t, peer, n.next())
	for range 99 {
		require.Equal(t, a, n.next().idn.TenantID)
	}
	require.Nil(t, n.next())
}

func TestDrainAndRevokeDuringShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		a, b := f.active(t, "ok"), f.active(t, "ok")
		var group errgroup.Group
		for _, s := range []*Session{a, b} {
			group.Go(func() error { s.WriteLoop(t.Context(), &transport{}); s.Release(nil); return nil })
		}
		f.cancel()
		tick(time.Second)
		require.False(t, f.h.Ready())
		id := f.m.id
		f.h.SessionsRevoked(id.TenantID, id.UserID, []uuid.UUID{id.ClientID})
		require.NoError(t, group.Wait())
		require.ElementsMatch(t, []int{1001, 4401}, []int{a.ending.code, b.ending.code})
	})
}
