package biz

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestAuthenticationBudget(t *testing.T) {
	for _, tc := range []struct {
		token  string
		err    error
		code   int
		second bool
	}{
		{"invalid", ErrTokenInvalid, 4401, false},
		{"expired", ErrUnauthorized, 4401, true},
		{"stale", ErrUnauthorized, 4401, true},
		{"unavailable", ErrUnavailable, 1011, true},
	} {
		t.Run(tc.token, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := start(t)
				s := f.open(t, false)
				tick(4500 * time.Millisecond)
				submit(t, s, tc.token)
				if tc.second {
					c := f.control(t, s)
					require.Error(t, c.Err)
					require.False(t, c.Closing)
					if tc.token == "unavailable" {
						e, ok := errors.AsType[*errorx.Error](c.Err)
						require.True(t, ok)
						require.Equal(t, "500", e.Metadata()["retry_after_ms"])
					}
					submit(t, s, tc.token)
					if tc.token != "unavailable" {
						require.Error(t, f.control(t, s).Err)
						tick(500 * time.Millisecond)
						require.Nil(t, take(s).msg)
					}
				}
				require.ErrorIs(t, s.ending.cause, tc.err)
				require.Equal(t, tc.code, s.ending.code)
			})
		})
	}
}

func TestAuthenticateConcurrentAndDelayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.open(t, false)
		tick(4 * time.Second)
		f.m.subscribe = func(context.Context) error { <-clock.Real().After(4 * time.Second); return nil }
		var g errgroup.Group
		s.Authenticate(t.Context(), &g, "one", "ok")
		s.Authenticate(t.Context(), &g, "two", "ok")
		require.ErrorIs(t, f.control(t, s).Err, errConflict)
		tick(3 * time.Second)
		require.Nil(t, take(s).msg)
		require.Nil(t, s.ending)
		tick(time.Second)
		require.NoError(t, g.Wait())
		require.Equal(t, "one", f.control(t, s).RequestID)
	})
}

func TestProcessingTimeoutAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.open(t, false)
		f.m.verify = func(ctx context.Context, _ string) (Identity, error) {
			<-ctx.Done()
			return Identity{}, ctx.Err()
		}
		submit(t, s, "unavailable")
		require.ErrorIs(t, f.control(t, s).Err, ErrUnavailable)
		f.m.verify = nil
		submit(t, s, "ok")
		require.NotNil(t, f.control(t, s).Session)
		s2 := f.open(t, false)
		submit(t, s2, "unavailable")
		require.ErrorIs(t, f.control(t, s2).Err, ErrUnavailable)
		tick(5 * time.Second)
		require.Nil(t, take(s2).msg)
		require.Equal(t, 1011, s2.ending.code)
	})
}

func TestRenewalRejectedOrAdopted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		for _, token := range []string{"invalid", "expired", "stale", "unavailable"} {
			submit(t, s, token)
			c := f.control(t, s)
			require.Error(t, c.Err)
			require.False(t, c.Closing)
			require.Equal(t, f.m.id.Expire, s.idn.Expire)
			require.Equal(t, activeState, stateOf(s))
		}
		fresh := f.m.id.renewed()
		f.m.tokens["new"] = fresh
		var recovered atomic.Bool
		f.m.setAllowed(func(context.Context, *principal.Principal) (map[string]bool, error) {
			if recovered.Load() {
				return map[string]bool{}, nil
			}
			return nil, ErrUnavailable
		})
		submit(t, s, "new")
		c := f.control(t, s)
		require.Equal(t, suspendedState, c.Session.State)
		require.Equal(t, fresh.Expire, s.idn.Expire)
		recovered.Store(true)
		tick(2 * time.Second)
		require.Equal(t, activeState, f.control(t, s).Session.State)
		tick(time.Hour)
		require.Nil(t, s.ending)
		tick(time.Hour)
		require.Nil(t, take(s).msg)
		require.ErrorIs(t, s.ending.cause, ErrExpired)
	})
}

func TestMismatchedSessionCloses(t *testing.T) {
	for _, claim := range []string{"sub", "sid", "tid"} {
		t.Run(claim, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := start(t)
				s := f.active(t, "ok")
				id := f.m.id
				switch claim {
				case "sub":
					id.UserID = newID()
				case "tid":
					id.TenantID = newID()
				case "sid":
					id.ClientID = newID()
				}
				f.m.tokens["other"] = id
				submit(t, s, "other")
				require.ErrorIs(t, s.ending.cause, ErrSessionMismatch)
				require.Equal(t, 4403, s.ending.code)
			})
		})
	}
}

func TestUserVersionRetainedUntilRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		id := f.m.id
		f.h.UserVersionRaised(id.TenantID, id.UserID, 5)
		f.h.UserVersionRaised(id.TenantID, id.UserID, 2)
		tick(0)
		require.Zero(t, f.m.versions.Load())
		require.Equal(t, renewState, stateOf(s))
		require.True(t, s.deadline.IsZero())
		tick(10 * time.Second)
		c := f.control(t, s)
		end := s.now().Add(time.Minute)
		require.Equal(t, end, c.Session.Deadline)
		s.Subscribe("forbidden", Subscription{ID: "denied", Types: Task})
		require.ErrorIs(t, f.control(t, s).Err, ErrRefresh)
		f.h.PermissionReset()
		tick(2 * time.Second)
		require.Equal(t, renewState, stateOf(s))
		for _, v := range []int64{1, 2, 4} {
			id.UserVersion = v
			f.m.tokens["older"] = id
			submit(t, s, "older")
			require.ErrorIs(t, f.control(t, s).Err, ErrRefresh)
			require.Equal(t, end, s.deadline)
		}
		id.UserVersion = 5
		f.m.tokens["fresh"] = id.renewed()
		submit(t, s, "fresh")
		c = f.control(t, s)
		require.Equal(t, activeState, c.Session.State)
		require.True(t, c.Session.Deadline.IsZero())
		f.h.UserVersionRaised(id.TenantID, id.UserID, 6)
		c = f.control(t, s)
		require.Equal(t, renewState, c.Session.State)
		tick(time.Minute)
		require.Nil(t, take(s).msg)
		require.ErrorIs(t, s.ending.cause, ErrRefresh)
	})
}

func TestConcurrentRegistrationAndSignals(t *testing.T) {
	for _, mode := range []string{"revoked", "disabled", "raised", "permission"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := start(t)
				s := f.open(t, false)
				id := f.m.id
				gate := make(chan struct{})
				f.m.setAllowed(func(context.Context, *principal.Principal) (map[string]bool, error) {
					<-gate
					return map[string]bool{}, nil
				})
				var g errgroup.Group
				s.Authenticate(t.Context(), &g, "login", "ok")
				tick(0)
				require.NotNil(t, s.tenant.Load())
				var want error
				switch mode {
				case "revoked":
					f.h.SessionsRevoked(id.TenantID, id.UserID, []uuid.UUID{id.ClientID})
					want = ErrRevoked
				case "disabled":
					f.h.TenantDisabled(id.TenantID, id.Issued)
					want = ErrDisabled
				case "raised":
					f.h.UserVersionRaised(id.TenantID, id.UserID, 2)
					want = ErrRefresh
				case "permission":
					f.m.setLookup(func(context.Context, []string) (int64, bool, error) { return 2, true, nil })
					f.h.PermissionChanged(id.TenantID, 2, 1)
					want = ErrRefresh
				}
				close(gate)
				require.NoError(t, g.Wait())
				if errors.Is(want, ErrRefresh) {
					require.ErrorIs(t, f.control(t, s).Err, want)
				} else {
					require.ErrorIs(t, s.ending.cause, want)
				}
				require.False(t, s.active)
			})
		})
	}
}

func TestRevocationsOutliveTenantAndEvictOldest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) { o.Revocation.MaxRecords = 3 })
		id := f.m.id
		s := f.active(t, "ok")
		f.h.TenantDisabled(id.TenantID, id.Issued)
		require.ErrorIs(t, s.ending.cause, ErrDisabled)
		s.Release(nil)
		tick(31 * time.Second)
		require.Nil(t, f.h.tenant(id.TenantID))
		f.h.PermissionReset()
		s = f.open(t, false)
		submit(t, s, "ok")
		require.ErrorIs(t, s.ending.cause, ErrDisabled)
		fresh := id.renewed()
		fresh.Issued = id.Issued.Add(5 * time.Second)
		fresh.ClientID = newID()
		fresh.Principal.PlatformAdmin = true
		f.m.tokens["fresh"] = fresh
		active := f.active(t, "fresh")
		f.h.TenantDisabled(id.TenantID, id.Issued.Add(-time.Minute))
		require.Nil(t, active.ending)
		f.h.SessionsRevoked(id.TenantID, id.UserID, []uuid.UUID{id.ClientID})
		require.Nil(t, active.ending)
		f.h.UserVersionRaised(id.TenantID, id.UserID, 3)
		require.Equal(t, renewState, f.control(t, active).Session.State)
		f.h.SessionsRevoked(id.TenantID, id.UserID, []uuid.UUID{id.ClientID, fresh.ClientID})
		require.Equal(t, int64(1), f.m.evicted.Load())
		require.ErrorIs(t, active.ending.cause, ErrRevoked)
		require.ErrorIs(t, f.h.records.check(id, 0), ErrRevoked)
		tick(19 * time.Minute)
		f.h.SessionsRevoked(id.TenantID, id.UserID, []uuid.UUID{id.ClientID})
		tick(2 * time.Minute)
		require.NoError(t, f.h.records.check(fresh, 0))
		require.ErrorIs(t, f.h.records.check(id, 0), ErrRevoked)
		tick(19 * time.Minute)
		require.NoError(t, f.h.records.check(id, 0))
	})
}

func TestSSEPreparesAllOrFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.open(t, true)
		id := f.m.id
		require.NoError(t, s.PrepareSSE(t.Context(), "ok", []Subscription{
			{ID: "task", Types: Task}, {ID: "read", Types: Status, Devices: []uuid.UUID{newID()}},
		}))
		require.Equal(t, activeState, f.control(t, s).Session.State)
		require.Equal(t, "task", f.control(t, s).Subscription.ID)
		require.Equal(t, "read", f.control(t, s).Subscription.ID)
		f.h.UserVersionRaised(id.TenantID, id.UserID, 3)
		tick(0)
		require.ErrorIs(t, s.ending.cause, ErrRefresh)
		rejected := f.open(t, true)
		require.ErrorIs(t, rejected.PrepareSSE(t.Context(), "expired", nil), ErrExpired)
	})
}
