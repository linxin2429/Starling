package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

func TestCallerFrom(t *testing.T) {
	t.Parallel()
	_, err := CallerFrom(context.Background())
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = CallerFrom(principal.WithPrincipal(context.Background(), &principal.Principal{Type: principal.TypeService}))
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))

	tid := uuid.New()
	c, err := CallerFrom(principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: "u", TenantID: tid.String(), PlatformAdmin: true,
		HomeTenantID: biz.PlatformTenantID.String(),
	}))
	require.NoError(t, err)
	assert.Equal(t, tid, c.TenantID)
	assert.True(t, c.IsPlatformAdmin())
	c.Principal = &principal.Principal{Type: principal.TypeUser, TenantID: tid.String()}
	assert.False(t, c.IsPlatformAdmin())

	_, err = parseID("bad", biz.ErrUserNotFound)
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	id, err := parseID(tid.String(), biz.ErrUserNotFound)
	require.NoError(t, err)
	assert.Equal(t, tid, id)
}

func TestInternalResolveRolePermissions(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	repo := mock.NewMockVersionRepo(ctrl)
	roles := mock.NewMockRolePermissionReader(ctrl)
	svc := NewInternalService(biz.NewRoleResolver(snapshotTx{}, roles, repo))
	tid := uuid.New()
	repo.EXPECT().GetTenantSetting(gomock.Any(), tid).Return(&biz.TenantSetting{PermVersion: 3}, nil)
	roles.EXPECT().RolePermissionsByCode(gomock.Any(), tid, "ops").Return([]string{"a:b:c"}, nil)
	resp, err := svc.ResolveRolePermissions(t.Context(), &iamv1.ResolveRolePermissionsRequest{TenantId: tid.String(), Role: "ops"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a:b:c"}, resp.GetPermissions())
	assert.Equal(t, int64(3), resp.GetPermVersion())

	_, err = svc.ResolveRolePermissions(t.Context(), &iamv1.ResolveRolePermissionsRequest{TenantId: "bad", Role: "ops"})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	repo.EXPECT().GetTenantSetting(gomock.Any(), tid).Return(nil, biz.ErrTenantNotFound)
	_, err = svc.ResolveRolePermissions(t.Context(), &iamv1.ResolveRolePermissionsRequest{TenantId: tid.String(), Role: "ops"})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

type snapshotTx struct{}

func (snapshotTx) InTx(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

func (snapshotTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}
