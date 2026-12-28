package service

import (
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

func TestResolvedAccessKeyToProto(t *testing.T) {
	t.Parallel()
	appID, d1, d2 := uuid.New(), uuid.New(), uuid.New()
	expire := appSvcNow.Add(time.Hour)
	base := func(mutate func(*biz.App)) *biz.App {
		a := &biz.App{ID: appID, TenantID: userTestTenant, DisplayName: "订单同步", State: biz.AppStateActive}
		if mutate != nil {
			mutate(a)
		}
		return a
	}
	cases := []struct {
		name string
		in   *biz.ResolvedAccessKey
		want *iamv1.ResolveAccessKeyResponse
	}{
		{
			name: "全部字段",
			in: &biz.ResolvedAccessKey{
				TenantID: userTestTenant,
				App: base(func(a *biz.App) {
					a.IPAllowlist = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("2001:db8::/32")}
					a.RateLimit = &biz.AppRateLimit{RPS: 10, Burst: 20}
				}),
				Secret: []byte("sk-plain"), RoleCodes: []string{"a", "b"}, Scopes: []string{"device:x:read"},
				Scope:    biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: []uuid.UUID{d1, d2}},
				ExpireAt: &expire,
			},
			want: &iamv1.ResolveAccessKeyResponse{
				TenantId: userTestTenant.String(), AppId: appID.String(), AppDisplayName: "订单同步",
				SecretAccessKey: "sk-plain", RoleCodes: []string{"a", "b"}, Scopes: []string{"device:x:read"},
				DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM, DepartmentIds: []string{d1.String(), d2.String()},
				IpAllowlist: []string{"10.0.0.0/8", "2001:db8::/32"},
				RateLimit:   &iamv1.App_RateLimit{RequestsPerSecond: 10, Burst: 20},
				ExpireTime:  timestamppb.New(expire),
			},
		},
		{
			name: "限流、白名单、过期时间为空时省略",
			in: &biz.ResolvedAccessKey{
				TenantID: userTestTenant, App: base(nil), Secret: []byte("s"), RoleCodes: []string{"a"},
				Scopes: []string{"*"}, Scope: biz.ComposedScope{Scope: biz.DataScopeSelf},
			},
			want: &iamv1.ResolveAccessKeyResponse{
				TenantId: userTestTenant.String(), AppId: appID.String(), AppDisplayName: "订单同步",
				SecretAccessKey: "s", RoleCodes: []string{"a"}, Scopes: []string{"*"},
				DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := resolvedAccessKeyToProto(c.in)
			assert.True(t, proto.Equal(c.want, got), "want %v\ngot  %v", c.want, got)
		})
	}

	// 数据范围枚举逐一映射。
	for scope, want := range map[biz.DataScope]iamv1.DataScope{
		biz.DataScopeAll:                iamv1.DataScope_DATA_SCOPE_ALL,
		biz.DataScopeDepartmentAndBelow: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW,
		biz.DataScopeDepartment:         iamv1.DataScope_DATA_SCOPE_DEPARTMENT,
		biz.DataScopeCustom:             iamv1.DataScope_DATA_SCOPE_CUSTOM,
		biz.DataScopeSelf:               iamv1.DataScope_DATA_SCOPE_SELF,
	} {
		got := resolvedAccessKeyToProto(&biz.ResolvedAccessKey{App: base(nil), Scope: biz.ComposedScope{Scope: scope}})
		assert.Equal(t, want, got.GetDataScope(), scope)
	}
}

func TestInternalResolveAccessKey(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	cat, err := catalog.Load()
	require.NoError(t, err)
	tenants, apps, keys := mock.NewMockTenantReader(ctrl), mock.NewMockAppRepo(ctrl), mock.NewMockAccessKeyRepo(ctrl)
	roles, users, deps := mock.NewMockRoleRepo(ctrl), mock.NewMockUserRepo(ctrl), mock.NewMockDepartmentRepo(ctrl)
	sealer := mock.NewMockSecretSealer(ctrl)
	svc := NewInternalService(nil)
	svc.SetAccessKeys(biz.NewAccessKeyResolver(biz.AccessKeyResolverDeps{
		Tx: snapshotTx{}, Tenants: tenants, Features: biz.NewFeatureGate(cat, tenants, nil), Apps: apps, Keys: keys,
		Roles: roles, Users: users, Departments: deps, Sealer: sealer, Composer: biz.NewDataScopeComposer(nil),
		Clock: clock.NewFake(appSvcNow),
	}))
	ak := biz.FormatAccessKeyID(userTestTenant, [16]byte{9})
	apigw := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeService, ID: biz.AccessKeyResolverService,
	})

	// biz 错误原样透传：非 apigw 调用方、未命中。
	_, err = svc.ResolveAccessKey(t.Context(), &iamv1.ResolveAccessKeyRequest{AccessKeyId: ak})
	assert.Equal(t, errorx.ReasonPermissionDenied, errorx.ReasonOf(err))
	_, err = svc.ResolveAccessKey(apigw, &iamv1.ResolveAccessKeyRequest{AccessKeyId: "ak2-x"})
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

	// 命中：响应由解析结果组装，SK 为解密后的明文。
	appID, ownerID, keyID := uuid.New(), uuid.New(), uuid.New()
	tenants.EXPECT().GetTenant(gomock.Any(), userTestTenant).
		Return(&biz.Tenant{ID: userTestTenant, State: biz.TenantActive, PlanCode: "standard"}, nil)
	keys.EXPECT().GetAccessKeyByAKID(gomock.Any(), userTestTenant, ak).Return(&biz.AccessKey{
		ID: keyID, TenantID: userTestTenant, AppID: appID, AccessKeyID: ak, SecretCipher: []byte("c"),
	}, nil)
	apps.EXPECT().GetApp(gomock.Any(), userTestTenant, appID, biz.LockNone).Return(&biz.App{
		ID: appID, TenantID: userTestTenant, DisplayName: "订单同步", State: biz.AppStateActive, OwnerUserID: ownerID, Revision: 9,
	}, nil)
	roles.EXPECT().SubjectRoles(gomock.Any(), userTestTenant, biz.SubjectApp, appID).
		Return([]*biz.Role{{ID: uuid.New(), Code: "ops", DataScope: biz.DataScopeAll}}, nil)
	users.EXPECT().GetUser(gomock.Any(), userTestTenant, ownerID, biz.LockNone).
		Return(&biz.User{ID: ownerID, TenantID: userTestTenant, State: biz.UserActive}, nil)
	sealer.EXPECT().OpenSecret(gomock.Any(), userTestTenant, keyID, []byte("c")).Return([]byte("sk-plain"), nil)
	resp, err := svc.ResolveAccessKey(apigw, &iamv1.ResolveAccessKeyRequest{AccessKeyId: ak})
	require.NoError(t, err)
	assert.True(t, proto.Equal(&iamv1.ResolveAccessKeyResponse{
		TenantId: userTestTenant.String(), AppId: appID.String(), AppDisplayName: "订单同步",
		AccessKeyRef: keyID.String(), AppRevision: 9,
		SecretAccessKey: "sk-plain", RoleCodes: []string{"ops"}, Scopes: []string{"*"},
		DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
	}, resp), "%v", resp)
}
