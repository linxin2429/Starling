package biz

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/principal"
)

func TestResolveSupersessionAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		old, next := newID(), newID()
		f.sub(t, s, "watch", Property, old)
		gate := make(chan struct{})
		f.m.setResolve(func(ctx context.Context, _ ScopeSnapshot, _ []uuid.UUID) ([]uuid.UUID, error) {
			select {
			case <-gate:
				return nil, ErrUnavailable.WithMetadata("retry_after_ms", "100")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		sub := Subscription{ID: "watch", Types: Status, Devices: []uuid.UUID{next}}
		s.Subscribe("old", sub)
		tick(0)
		dispatch(s, Property, old, "while-replacing")
		require.Equal(t, "while-replacing", string(take(s).msg.Data))
		s.Subscribe("replacement", sub)
		c := f.control(t, s)
		require.ErrorIs(t, c.Err, errConflict)
		require.Equal(t, "old", c.RequestID)
		tick(10 * time.Second)
		c = f.control(t, s)
		require.Equal(t, "replacement", c.RequestID)
		require.ErrorIs(t, c.Err, ErrUnavailable)
		require.Empty(t, s.deferred)
		dispatch(s, Property, old, "retained")
		require.Equal(t, "retained", string(take(s).msg.Data))
		s.Subscribe("pending", sub)
		tick(0)
		s.Unsubscribe("cancel", "watch")
		require.ErrorIs(t, f.control(t, s).Err, errConflict)
		require.Equal(t, "cancel", f.control(t, s).RequestID)
		close(gate)
		tick(0)
		require.Zero(t, f.h.devices.Load())
		require.Empty(t, s.pending)
		require.Empty(t, s.visible)
		require.Empty(t, s.known)
	})
}

func TestOrgChangeDiscardsInflight(t *testing.T) {
	for _, pending := range []bool{true, false} {
		t.Run(strconv.FormatBool(pending), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := start(t)
				f.m.id.Principal.DataScope = principal.ScopeOrgAndBelow
				s := f.active(t, "ok")
				d := newID()
				if !pending {
					f.sub(t, s, "watch", Property, d)
				}
				inflight := make(chan struct{})
				var calls atomic.Int64
				f.m.setResolve(func(_ context.Context, _ ScopeSnapshot, ids []uuid.UUID) ([]uuid.UUID, error) {
					switch calls.Add(1) {
					case 1:
						<-inflight
						return nil, nil
					case 2:
						return ids, nil
					default:
						return nil, nil
					}
				})
				if pending {
					s.Subscribe("start", Subscription{ID: "watch", Types: Property, Devices: []uuid.UUID{d}})
				} else {
					s.mu.Lock()
					s.requestRefreshLocked("periodic", false)
					s.mu.Unlock()
				}
				tick(0)
				require.Equal(t, int64(1), calls.Load())
				f.h.PermissionChanged(f.m.id.TenantID, 1, 1)
				close(inflight)
				tick(500 * time.Millisecond)
				require.Equal(t, suspendedState, stateOf(s))
				require.Zero(t, s.controls.count)
				dispatch(s, Property, d, "during-pause")
				require.Nil(t, take(s).msg)
				tick(500 * time.Millisecond)
				require.Equal(t, activeState, stateOf(s))
				if pending {
					require.Empty(t, f.control(t, s).Subscription.Unavailable)
				} else {
					require.Equal(t, "during-pause", string(take(s).msg.Data))
				}
				dispatch(s, Property, d, "queued")
				tick(10 * time.Second)
				require.Equal(t, int64(3), calls.Load())
				require.Equal(t, []uuid.UUID{d}, f.control(t, s).Subscription.Unavailable)
				dispatch(s, Property, d, "after")
				require.Nil(t, take(s).msg)
				f.h.PermissionChanged(f.m.id.TenantID, 1, 1)
				tick(2 * time.Second)
				require.Equal(t, int64(3), calls.Load())
			})
		})
	}
}

func ids(n int) []uuid.UUID {
	out := make([]uuid.UUID, n)
	for i := range out {
		out[i] = newID()
	}
	return out
}

func TestVisibilityDeadlinePerDevice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		old := newID()
		f.sub(t, s, "old", Property, old)
		var deny atomic.Bool
		f.m.setResolve(func(_ context.Context, _ ScopeSnapshot, devices []uuid.UUID) ([]uuid.UUID, error) {
			if !deny.Load() {
				return devices, nil
			}
			return slices.DeleteFunc(devices, func(id uuid.UUID) bool { return id == old }), nil
		})
		tick(3 * time.Minute)
		deny.Store(true)
		f.sub(t, s, "fresh", Property, newID())
		dispatch(s, Property, old, "stale")
		tick(2 * time.Minute)
		require.Equal(t, []uuid.UUID{old}, f.control(t, s).Subscription.Unavailable)
		require.Equal(t, activeState, stateOf(s))
		require.Empty(t, s.updates.buf[:s.updates.count])
	})
}

func TestPartialRefreshCannotPostponeDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) { o.Capacity.DevicesPerConnection = 1500 })
		s := f.active(t, "ok")
		for i := range 3 {
			f.sub(t, s, strconv.Itoa(i), Property, ids(400)...)
		}
		var recovered atomic.Bool
		var batches atomic.Int64
		f.m.setResolve(func(_ context.Context, _ ScopeSnapshot, devices []uuid.UUID) ([]uuid.UUID, error) {
			if batches.Add(1) > 1 && !recovered.Load() {
				return nil, ErrUnavailable
			}
			return devices, nil
		})
		tick(5 * time.Minute)
		require.GreaterOrEqual(t, batches.Load(), int64(2))
		require.Equal(t, suspendedState, stateOf(s))
		tick(5 * time.Second)
		require.Equal(t, suspendedState, f.control(t, s).Session.State)
		recovered.Store(true)
		tick(40 * time.Second)
		require.Equal(t, activeState, f.control(t, s).Session.State)
		s.mu.Lock()
		n := len(s.known)
		nfresh := 0
		for _, v := range s.known {
			if s.now().Sub(v.checked) < 5*time.Minute {
				nfresh++
			}
		}
		s.mu.Unlock()
		require.Equal(t, 1200, n)
		require.Equal(t, n, nfresh)
	})
}

func TestResolutionBatchDeduplicatesAndSplits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		ss := make([]*Session, 4)
		for i := range ss {
			ss[i] = f.active(t, "ok")
		}
		require.Equal(t, int64(1), f.m.starts.Load())
		gate := make(chan struct{})
		batches := make(chan int, 4)
		f.m.setResolve(func(_ context.Context, _ ScopeSnapshot, devices []uuid.UUID) ([]uuid.UUID, error) {
			batches <- len(devices)
			<-gate
			return devices, nil
		})
		all := ids(1200)
		for i, r := range [][2]int{{0, 1}, {0, 500}, {450, 950}, {800, 1200}} {
			ss[i].Subscribe("id", Subscription{ID: "watch", Types: Property, Devices: all[r[0]:r[1]]})
			tick(0)
		}
		require.Len(t, batches, 1)
		close(gate)
		tick(0)
		require.Len(t, batches, 3)
		require.Equal(t, 1, <-batches)
		require.Equal(t, 1000, <-batches)
		require.Equal(t, 200, <-batches)
		for _, s := range ss {
			require.Empty(t, f.control(t, s).Subscription.Unavailable)
		}
		require.Equal(t, int64(1401), f.h.devices.Load())
	})
}

func TestFiftyNotificationsShareNoControlCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		d := newID()
		for i := range 50 {
			f.sub(t, s, strconv.Itoa(i), Status, d)
		}
		require.Equal(t, int64(1), f.h.devices.Load())
		f.m.setResolve(func(context.Context, ScopeSnapshot, []uuid.UUID) ([]uuid.UUID, error) { return nil, nil })
		tick(5 * time.Minute)
		require.Zero(t, s.controls.count)
		require.Zero(t, f.h.queued.Load())
		seen := map[string]bool{}
		for range 50 {
			c := f.control(t, s)
			require.Empty(t, c.RequestID)
			require.Equal(t, []uuid.UUID{d}, c.Subscription.Unavailable)
			seen[c.Subscription.ID] = true
		}
		require.Len(t, seen, 50)
	})
}

func TestConcurrentDispatchSubscribeAndPurge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		a, b := newID(), newID()
		f.sub(t, s, "watch", Property, a)
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 5000 {
				dispatch(s, Property, a, "a")
				dispatch(s, Status, b, "b")
			}
		})
		for range 15 {
			s.Subscribe("first", Subscription{ID: "watch", Types: Property, Devices: []uuid.UUID{a}})
			s.Subscribe("second", Subscription{ID: "watch", Types: Status, Devices: []uuid.UUID{b}})
			s.Unsubscribe("stop", "watch")
		}
		wg.Wait()
		tick(0)
		require.Nil(t, s.ending)
		require.Zero(t, s.updates.count)
		require.Empty(t, s.tenant.Load().index)
		require.Zero(t, f.h.devices.Load())
	})
}
