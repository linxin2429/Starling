package query

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

type lookupFunc func(context.Context, Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error)

func (f lookupFunc) Lookup(ctx context.Context, a Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	return f(ctx, a, ids)
}

func TestCaller(t *testing.T) {
	ctx := t.Context()
	_, err := Caller(ctx)
	require.True(t, errorx.IsCode(err, errorx.CodeUnauthenticated))
	id, tenant := idgen.NewString(), idgen.New()
	p := &principal.Principal{ID: id, Type: principal.TypeUser, TenantID: tenant.String(), OrgIDs: []string{idgen.NewString()}}
	ctx = principal.WithPrincipal(ctx, p)
	for _, scope := range []principal.DataScope{
		principal.ScopeAll, principal.ScopeOrgAndBelow, principal.ScopeOrg,
		principal.ScopeSelf, principal.ScopeCustom, principal.ScopeUnspecified,
	} {
		p.DataScope = scope
		a, err := Caller(ctx)
		require.NoError(t, err)
		require.Equal(t, scope, a.Scope.DataScope)
		require.Equal(t, p.OrgIDs, a.Scope.DepartmentIDs)
		require.Equal(t, tenant, a.TenantID)
		if scope == principal.ScopeSelf {
			require.Equal(t, "user:"+id, a.Scope.Creator)
		} else {
			require.Empty(t, a.Scope.Creator)
		}
	}
	p.PlatformAdmin = true
	p.HomeTenantID = idgen.NewString()
	a, err := Caller(ctx)
	require.NoError(t, err)
	require.Equal(t, principal.ScopeAll, a.Scope.DataScope)
	require.Equal(t, tenant, a.TenantID)
	p.Type = principal.TypeApp
	p.DataScope = principal.ScopeSelf
	a, err = Caller(ctx)
	require.NoError(t, err)
	require.Equal(t, "app:"+id, a.Scope.Creator)
	p.ID = ""
	a, err = Caller(ctx)
	require.NoError(t, err)
	require.Equal(t, principal.ScopeUnspecified, a.Scope.DataScope)
	p.Type = principal.TypeService
	_, err = Caller(ctx)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}

func TestVisibilitySerializesOnlyQueuedRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type call struct {
			scope Scope
			ids   []uuid.UUID
			reply chan map[uuid.UUID]uuid.UUID
		}
		calls := make(chan call, 10)
		source := lookupFunc(func(ctx context.Context, a Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
			c := call{a.Scope, ids, make(chan map[uuid.UUID]uuid.UUID, 1)}
			calls <- c
			select {
			case v := <-c.reply:
				return v, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		v := NewVisibility(source, 4*time.Second, clock.Real())
		actor := Actor{TenantID: idgen.New(), Scope: Scope{DataScope: principal.ScopeAll}}
		other := actor
		other.Scope = Scope{DataScope: principal.ScopeSelf, Creator: "user:" + idgen.NewString()}
		x, y, z, pid := idgen.New(), idgen.New(), idgen.New(), idgen.New()
		var wg sync.WaitGroup
		resolve := func(ctx context.Context, a Actor, ids ...uuid.UUID) <-chan error {
			result := make(chan error, 1)
			wg.Go(func() { _, err := v.Resolve(ctx, a, ids, pid); result <- err })
			synctest.Wait()
			return result
		}
		first := resolve(t.Context(), actor, x)
		current := <-calls
		ctx, cancel := context.WithCancel(t.Context())
		second := resolve(ctx, actor, x, y)
		third := resolve(t.Context(), actor, y, z)
		fourth := resolve(t.Context(), other, x)
		require.Empty(t, calls)
		current.reply <- map[uuid.UUID]uuid.UUID{x: pid}
		require.NoError(t, <-first)
		merged := <-calls
		require.Equal(t, []uuid.UUID{x, y, z}, merged.ids)
		cancel()
		require.ErrorIs(t, <-second, context.Canceled)
		// 第二个请求发出后才到达的请求不能复用第二次解析，即便设备相同。
		fifth := resolve(t.Context(), actor, y)
		merged.reply <- map[uuid.UUID]uuid.UUID{y: pid, z: pid}
		require.NoError(t, <-third)
		separate := <-calls
		require.Equal(t, other.Scope, separate.scope)
		separate.reply <- map[uuid.UUID]uuid.UUID{x: pid}
		require.NoError(t, <-fourth)
		last := <-calls
		last.reply <- nil
		require.ErrorIs(t, <-fifth, biz.ErrDeviceNotFound)
		wg.Wait()
		v.Close()
		_, err := v.Resolve(t.Context(), actor, []uuid.UUID{x}, pid)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	})
}

func TestVisibilityFailClosedAndBound(t *testing.T) {
	v := NewVisibility(nil, time.Second, clock.Real())
	ids := make([]uuid.UUID, 1000)
	for i := range ids {
		ids[i] = idgen.New()
	}
	tenant := idgen.New()
	_, err := v.Resolve(t.Context(), Actor{TenantID: tenant}, ids, uuid.Nil)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	require.Len(t, strings.Split(errorx.From(err).Metadata()["devices"], ","), 10)
	_, err = verify(ids[:1], idgen.New(), map[uuid.UUID]uuid.UUID{ids[0]: idgen.New()})
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	canceled := make(chan struct{})
	close(canceled)
	v.queues[tenant] = []*waiting{{done: canceled}, {ids: ids}, {ids: []uuid.UUID{idgen.New()}}}
	batch, devices := v.take(tenant)
	require.Len(t, batch, 1)
	require.Len(t, devices, 1000)
	batch, devices = v.take(tenant)
	require.Len(t, batch, 1)
	require.Len(t, devices, 1)
	v.Close()
}

func TestVisibilityRetriesOnlyRateLimit(t *testing.T) {
	for _, tt := range []struct {
		name          string
		timeout       time.Duration
		first, second error
		calls         int
	}{
		{"rate limit", time.Second, biz.ErrRateLimited, nil, 2},
		{"twice", time.Second, biz.ErrRateLimited, biz.ErrRateLimited, 2},
		{"deadline", time.Millisecond, biz.ErrRateLimited, biz.ErrRateLimited, 1},
		{"unavailable", time.Second, biz.ErrUnavailable, biz.ErrUnavailable, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := 0
				source := lookupFunc(func(context.Context, Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
					n++
					if n == 1 {
						return nil, tt.first
					}
					return nil, tt.second
				})
				v := NewVisibility(source, tt.timeout, clock.Real())
				_, err := v.lookup(t.Context(), Actor{}, nil, []*waiting{{}})
				require.True(t, errors.Is(err, tt.second))
				require.Equal(t, tt.calls, n)
				v.Close()
			})
		})
	}
}

func TestVisibilityShortApplicantDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		source := lookupFunc(func(context.Context, Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
			n++
			return nil, biz.ErrRateLimited
		})
		v := NewVisibility(source, time.Second, clock.Real())
		a := Actor{TenantID: idgen.New(), Scope: Scope{DataScope: principal.ScopeAll}}
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		_, err := v.Resolve(ctx, a, []uuid.UUID{idgen.New()}, uuid.Nil)
		require.ErrorIs(t, err, biz.ErrRateLimited)
		v.Close()
		require.Equal(t, 1, n)
	})
}
