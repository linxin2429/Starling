package biz_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

func TestCallerResolver(t *testing.T) {
	t.Parallel()
	tenant := uuid.New()
	roleRows := []*biz.Role{
		{Code: "ops", Permissions: []string{"iam:user:read", "device:*:*"}},
		{Code: "viewer", Permissions: []string{"iam:department:read"}},
	}
	cases := []struct {
		name    string
		p       *principal.Principal
		load    bool
		allows  []string
		denies  []string
		wantErr bool
	}{
		{
			name: "用户为角色权限并集", load: true,
			p: &principal.Principal{
				Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(),
				Roles: []string{"ops", "viewer"}, DataScope: principal.ScopeAll,
			},
			allows: []string{"iam:user:read", "iam:department:read", "device:thing:control"},
			denies: []string{"iam:user:create"},
		},
		{
			name: "应用按 scopes 收窄", load: true,
			p: &principal.Principal{
				Type: principal.TypeApp, ID: uuid.NewString(), TenantID: tenant.String(),
				Roles: []string{"ops"}, Scopes: []string{"device:*:read"}, DataScope: principal.ScopeAll,
			},
			allows: []string{"device:thing:read"},
			denies: []string{"device:thing:control", "iam:user:read"},
		},
		{
			name: "padm 不读取角色",
			p: &principal.Principal{
				Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(),
				PlatformAdmin: true,
			},
			denies: []string{"iam:user:read"},
		},
		{
			name: "没有角色时权限为空",
			p: &principal.Principal{
				Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(),
				DataScope: principal.ScopeSelf,
			},
			denies: []string{"iam:user:read"},
		},
		{
			name: "租户非法",
			p: &principal.Principal{
				Type: principal.TypeUser, ID: uuid.NewString(), TenantID: "bad",
				Roles: []string{"ops"},
			},
			wantErr: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			roles := mock.NewMockRoleRepo(ctrl)
			if c.load {
				roles.EXPECT().GetRolesByCodes(gomock.Any(), tenant, c.p.Roles).Return(roleRows, nil)
			}
			r := biz.NewCallerResolver(&fakeTx{}, roles, nil)
			caller, err := r.Resolve(principal.WithPrincipal(context.Background(), c.p))
			if c.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			for _, perm := range c.allows {
				assert.True(t, caller.Permissions().AllowsCode(perm), perm)
			}
			for _, perm := range c.denies {
				assert.False(t, caller.Permissions().AllowsCode(perm), perm)
			}
		})
	}
}

func TestCallerResolverErrors(t *testing.T) {
	t.Parallel()
	_, err := biz.NewCallerResolver(&fakeTx{}, nil, nil).Resolve(context.Background())
	require.Error(t, err)

	ctrl := gomock.NewController(t)
	roles := mock.NewMockRoleRepo(ctrl)
	boom := errors.New("boom")
	roles.EXPECT().GetRolesByCodes(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, boom)
	p := &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: uuid.NewString(),
		Roles: []string{"ops"},
	}
	_, err = biz.NewCallerResolver(&fakeTx{}, roles, nil).Resolve(principal.WithPrincipal(context.Background(), p))
	require.ErrorIs(t, err, boom)
}
