package grant

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type grantSource struct {
	n        int
	product  uuid.UUID
	badEpoch bool
	fail     error
}

func (f *grantSource) Check(_ context.Context, g Snapshot) (Snapshot, error) {
	f.n++
	g.Epochs = Epochs{Tenant: 1, Principal: 2, Grant: 3}
	if f.badEpoch {
		g.Epochs.Grant = 7
	}
	g.UV, g.PV = 4, 5
	g.Scope = query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true, OrgTreeVersion: int64(f.n)}
	return g, f.fail
}

func (f *grantSource) Lookup(context.Context, query.Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	panic("意外弱读")
}

func (f *grantSource) CurrentTargets(_ context.Context, a query.Actor, s query.Selection) (query.TargetPage, error) {
	if a.Scope.OrgTreeVersion == 1 {
		return query.TargetPage{}, errorx.Aborted("DEVICE_ORG_TREE_CHANGED", "树已变化")
	}
	return query.TargetPage{Items: []query.Device{{Target: query.Target{DeviceID: s.IDs[0], ProductID: f.product}}}}, nil
}

func TestPersistentIdentity(t *testing.T) {
	ctx := t.Context()
	_, err := Caller(ctx, nil, false)
	require.Error(t, err)
	p := &principal.Principal{ID: idgen.NewString(), TenantID: idgen.NewString(), Type: principal.TypeApp}
	ctx = principal.WithPrincipal(ctx, p)
	_, err = Caller(ctx, []string{Property}, true)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	p.AccessKeyRef, p.AppRevision = idgen.NewString(), 2
	g, err := Caller(ctx, []string{Property, Property, State}, true)
	require.NoError(t, err)
	require.Equal(t, []string{State, Property}, g.Permissions)
	require.Equal(t, "app:"+p.ID, g.Creator())
	p.Type, p.HomeTenantID = principal.TypeUser, idgen.NewString()
	_, err = Caller(ctx, []string{Property}, true)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}

func TestRecheckAndDeviceRange(t *testing.T) {
	f := &grantSource{product: idgen.New()}
	v := query.NewVisibility(f, time.Second, clock.Real())
	defer v.Close()
	var result string
	svc := Service{IAM: f, Visibility: v, Observe: func(_ context.Context, _, r string) { result = r }}
	g := Snapshot{ID: idgen.New(), TenantID: idgen.New(), Type: principal.TypeUser, Permissions: []string{Property}}
	ctx := t.Context()
	ids := []uuid.UUID{idgen.New()}
	approved, err := svc.Devices(ctx, "export", g, f.product, ids)
	require.NoError(t, err)
	require.True(t, approved.All())
	require.Equal(t, 2, f.n)
	require.Equal(t, "allowed", result)
	approved.Version = 1
	f.badEpoch = true
	_, err = svc.Check(ctx, "export", approved)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	require.Equal(t, "denied", result)
	f.badEpoch = false
	f.fail = biz.ErrUnavailable
	_, err = svc.Check(ctx, "export", approved)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Equal(t, "unavailable", result)
	f.fail = nil
	_, err = svc.Devices(ctx, "export", approved, idgen.New(), ids)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	_, err = svc.Devices(ctx, "export", approved, uuid.Nil, ids)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	approved.Epochs.Principal = 0
	_, err = svc.Check(ctx, "export", approved)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}
