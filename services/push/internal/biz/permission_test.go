package biz

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/principal"
)

func TestTaskPermissions(t *testing.T) {
	for _, tc := range []struct {
		svc, name, code string
		k               TaskKind
	}{
		{"device", "import", importCode, Import},
		{"device", "export", exportCode, Export},
		{"data", "dlq_replay", replayCode, Replay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.k, LookupTask(tc.svc, tc.name))
			require.Zero(t, LookupTask("unregistered", tc.name))
			id := identity()
			for _, scope := range []principal.DataScope{
				principal.ScopeUnspecified, principal.ScopeSelf, principal.ScopeOrg, principal.ScopeOrgAndBelow,
				principal.ScopeCustom, principal.ScopeAll,
			} {
				id.Principal.DataScope = scope
				for _, padm := range []bool{false, true} {
					id.Principal.PlatformAdmin = padm
					for _, allowed := range []bool{false, true} {
						g := authorized(id, map[string]bool{tc.code: allowed})
						require.Equal(t, padm || allowed, g.mayRead(tc.k, "user:"+id.UserID.String()))
						require.Equal(t, padm || allowed && scope == principal.ScopeAll, g.mayRead(tc.k, "user:"+newID().String()))
					}
				}
			}
		})
	}
}

func TestScopeSnapshot(t *testing.T) {
	id := identity()
	id.Principal.DataScope = principal.ScopeCustom
	id.Principal.OrgIDs = []string{"d", "a", "d"}
	require.Equal(t, []string{"a", "d"}, id.scope().Departments())
	require.Equal(t, []string{"d", "a", "d"}, id.Principal.OrgIDs)
	id.Principal.DataScope = principal.ScopeSelf
	require.Equal(t, "user:"+id.Principal.ID, id.scope().Creator)
	require.Empty(t, id.scope().Departments())
	id.Principal.PlatformAdmin = true
	require.Equal(t, principal.ScopeAll, id.scope().Scope)
	require.False(t, id.checkVersion())
}

func TestPermissionVersionConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stale  bool
		seen   int64
		exists bool
		expect string
		calls  int64
	}{
		{"基准命中", true, 2, true, renewState, 0},
		{"广播高于实际值", false, 1, true, activeState, 1},
		{"跨越基准", false, 1002, true, renewState, 1},
		{"角色删除", false, 0, false, renewState, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := start(t)
				s := f.active(t, "ok")
				f.m.setAllowed(func(context.Context, *principal.Principal) (map[string]bool, error) {
					if tc.stale {
						return nil, ErrRefresh
					}
					return map[string]bool{propertyCode: true}, nil
				})
				f.m.setLookup(func(context.Context, []string) (int64, bool, error) { return tc.seen, tc.exists, nil })
				f.h.PermissionChanged(f.m.id.TenantID, 1002, 1)
				tick(0)
				require.Equal(t, tc.expect, stateOf(s))
				require.Equal(t, tc.calls, f.m.versions.Load())
			})
		})
	}
}

func TestPeriodicPermissionAppliesWithoutBroadcast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		f.m.setLookup(func(context.Context, []string) (int64, bool, error) {
			if f.m.versions.Load() == 1 {
				return 0, false, ErrUnavailable
			}
			return 2, true, nil
		})
		s := f.active(t, "ok")
		f.sub(t, s, "task", Task)
		tenant := s.tenant.Load()
		tenant.mu.RLock()
		delay := s.hub.deps.Clock.Until(tenant.permissionAt)
		tenant.mu.RUnlock()
		tick(delay)
		require.Equal(t, int64(1), f.m.versions.Load())
		require.Equal(t, activeState, stateOf(s))
		tick(2 * time.Second)
		require.Equal(t, renewState, f.control(t, s).Session.State)
	})
}

func TestStaleTokenRefreshesOlderPeersOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		id := f.m.id.renewed()
		id.Principal.PermVersion = 2
		f.m.tokens["v2"] = id
		fresh := f.active(t, "v2")
		f.m.setLookup(func(context.Context, []string) (int64, bool, error) { return 2, true, nil })
		f.m.setAllowed(func(_ context.Context, p *principal.Principal) (map[string]bool, error) {
			if p.PermVersion < 2 {
				return nil, ErrRefresh
			}
			return map[string]bool{importCode: true}, nil
		})
		submit(t, fresh, "ok")
		require.ErrorIs(t, f.control(t, fresh).Err, ErrRefresh)
		require.Equal(t, activeState, fresh.state)
		require.Equal(t, renewState, f.control(t, s).Session.State)
		require.Equal(t, int64(1), f.m.versions.Load())
	})
}

func TestRenewalCannotOverwritePermissionBroadcast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		id := f.m.id.renewed()
		id.Principal.PermVersion = 2
		f.m.tokens["v2"] = id
		gate := make(chan struct{})
		f.m.setLookup(func(context.Context, []string) (int64, bool, error) { return 3, true, nil })
		f.m.setAllowed(func(_ context.Context, p *principal.Principal) (map[string]bool, error) {
			if p.PermVersion == 2 {
				<-gate
			}
			return map[string]bool{commandCode: true}, nil
		})
		var group errgroup.Group
		s.Authenticate(t.Context(), &group, "renew", "v2")
		tick(0)
		f.h.PermissionChanged(id.TenantID, 3, 1)
		tick(0)
		require.Equal(t, renewState, stateOf(s))
		close(gate)
		require.NoError(t, group.Wait())
		require.ErrorIs(t, f.control(t, s).Err, ErrRefresh)
		require.Equal(t, renewState, f.control(t, s).Session.State)
		require.Equal(t, int64(1), s.idn.Principal.PermVersion)
	})
}

func TestChangeOfScopeAndPermissionsPurgesBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		d := newID()
		f.sub(t, s, "all", Property|Status|Task, d)
		self := "user:" + f.m.id.UserID.String()
		task(s, Import, self)
		task(s, Import, "user:another")
		task(s, Export, self)
		dispatch(s, Property, d, "gone")
		dispatch(s, Status, d, "retained")
		var allow atomic.Bool
		f.m.setAllowed(func(context.Context, *principal.Principal) (map[string]bool, error) {
			return map[string]bool{statusCode: true, importCode: true, exportCode: allow.Load()}, nil
		})
		submit(t, s, "ok")
		require.Equal(t, activeState, f.control(t, s).Session.State)
		require.Equal(t, Property, f.control(t, s).Subscription.Denied)
		require.Equal(t, 3, s.updates.count)
		id := f.m.id.renewed()
		id.Principal.DataScope = principal.ScopeSelf
		f.m.tokens["self"] = id
		gate := make(chan struct{})
		f.m.setResolve(func(_ context.Context, _ ScopeSnapshot, ids []uuid.UUID) ([]uuid.UUID, error) {
			<-gate
			return ids, nil
		})
		submit(t, s, "self")
		require.Equal(t, suspendedState, f.control(t, s).Session.State)
		task(s, Import, "user:another")
		require.Nil(t, take(s).msg)
		close(gate)
		tick(0)
		require.Equal(t, activeState, f.control(t, s).Session.State)
		require.Equal(t, 2, s.updates.count)
		require.Equal(t, self, string(take(s).msg.Data))
		require.Equal(t, "retained", string(take(s).msg.Data))
		require.Zero(t, s.dropped)
	})
}

func TestPermissionCheckRetainsUVAndRejectsStaleResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		id := f.m.id
		gate := make(chan struct{})
		f.m.setLookup(func(context.Context, []string) (int64, bool, error) {
			if f.m.versions.Load() == 1 {
				<-gate
				return 1, true, nil
			}
			return 3, true, nil
		})
		f.h.PermissionChanged(id.TenantID, 2, 2)
		tick(0)
		require.Equal(t, suspendedState, stateOf(s))
		f.h.PermissionChanged(id.TenantID, 3, 3)
		f.h.UserVersionRaised(id.TenantID, id.UserID, 4)
		close(gate)
		tick(0)
		require.Equal(t, renewState, stateOf(s))
		require.Equal(t, int64(4), s.minimumUV)
		require.Equal(t, int64(2), f.m.versions.Load())
	})
}
