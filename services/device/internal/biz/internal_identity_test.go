package biz_test

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

func TestInternalIdentityResolve(t *testing.T) {
	t.Parallel()
	const pk, dn = "a1B2c3D4e5F", "dev-0001"
	record := func(org uuid.UUID, by string, enabled bool) biz.IdentityRecord {
		return biz.IdentityRecord{
			DeviceID: testDeviceID, ProductID: testProduct, Enabled: enabled,
			Owner: biz.Owner{TenantID: testTenant, OrgID: org, CreatedBy: by},
		}
	}
	otherTenant := product(biz.NodeTypeDirect)
	otherTenant.TenantID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ff")
	tests := []struct {
		name  string
		scope biz.ScopeSnapshot
		// catalog 为产品目录的结果（nil 表示不应查询产品）。
		catalog *biz.Product
		// catalogErr 为产品目录返回的错误。
		catalogErr error
		scopeErr   error
		// rec 为仓储读到的设备（nil 且 read 为 true 时为不存在）。
		rec        *biz.IdentityRecord
		read       bool
		repoErr    error
		want       *biz.DeviceIdentity
		wantReason string
		wantErr    error
		wantField  string
	}{
		{
			name: "all_scope", scope: biz.ScopeSnapshot{DataScope: principal.ScopeAll}, catalog: ptr(product(0)),
			rec: ptr(record(deptB, otherUser, true)), read: true,
			want: &biz.DeviceIdentity{ProductID: testProduct, DeviceID: testDeviceID},
		},
		{
			name: "disabled", scope: biz.ScopeSnapshot{DataScope: principal.ScopeAll}, catalog: ptr(product(0)),
			rec: ptr(record(uuid.Nil, otherUser, false)), read: true,
			want: &biz.DeviceIdentity{ProductID: testProduct, DeviceID: testDeviceID, Disabled: true},
		},
		{
			name: "org_and_below_child", catalog: ptr(product(0)), read: true,
			scope: biz.ScopeSnapshot{DataScope: principal.ScopeOrgAndBelow, DepartmentIDs: []string{deptA.String()}},
			rec:   ptr(record(deptChild, otherUser, true)),
			want:  &biz.DeviceIdentity{ProductID: testProduct, DeviceID: testDeviceID},
		},
		{
			name: "self_scope_own", catalog: ptr(product(0)), read: true,
			scope: biz.ScopeSnapshot{DataScope: principal.ScopeSelf, Creator: testUser},
			rec:   ptr(record(uuid.Nil, testUser, true)),
			want:  &biz.DeviceIdentity{ProductID: testProduct, DeviceID: testDeviceID},
		},
		{
			name: "org_scope_invisible", catalog: ptr(product(0)), read: true,
			scope: biz.ScopeSnapshot{DataScope: principal.ScopeOrg, DepartmentIDs: []string{deptA.String()}},
			rec:   ptr(record(deptB, otherUser, true)), wantReason: "DEVICE_NOT_FOUND",
		},
		{
			name: "self_scope_other_creator", catalog: ptr(product(0)), read: true,
			scope: biz.ScopeSnapshot{DataScope: principal.ScopeSelf, Creator: testUser},
			rec:   ptr(record(uuid.Nil, otherUser, true)), wantReason: "DEVICE_NOT_FOUND",
		},
		{
			name: "unspecified_scope", catalog: ptr(product(0)), read: true,
			rec: ptr(record(uuid.Nil, otherUser, true)), wantReason: "DEVICE_NOT_FOUND",
		},
		{
			name: "self_scope_without_creator", scope: biz.ScopeSnapshot{DataScope: principal.ScopeSelf},
			wantReason: errorx.ReasonInvalidArgument, wantField: "scope.creator",
		},
		{
			name: "product_not_found", scope: biz.ScopeSnapshot{DataScope: principal.ScopeAll},
			catalog: ptr(product(0)), catalogErr: biz.ErrProductNotInCatalog, wantReason: "DEVICE_NOT_FOUND",
		},
		{
			name: "product_unavailable", scope: biz.ScopeSnapshot{DataScope: principal.ScopeAll},
			catalog: ptr(product(0)), catalogErr: errBoom, wantErr: errBoom,
		},
		{
			name: "product_other_tenant", scope: biz.ScopeSnapshot{DataScope: principal.ScopeAll},
			catalog: &otherTenant, wantReason: "DEVICE_NOT_FOUND",
		},
		{
			name: "device_not_found", scope: biz.ScopeSnapshot{DataScope: principal.ScopeAll}, catalog: ptr(product(0)),
			read: true, wantReason: "DEVICE_NOT_FOUND",
		},
		{
			name: "repo_error", scope: biz.ScopeSnapshot{DataScope: principal.ScopeAll}, catalog: ptr(product(0)),
			read: true, repoErr: errBoom, wantErr: errBoom,
		},
		{
			name: "scope_resolve_error", catalog: ptr(product(0)), scopeErr: errBoom, wantErr: errBoom,
			scope: biz.ScopeSnapshot{DataScope: principal.ScopeOrgAndBelow, DepartmentIDs: []string{deptA.String()}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			products, repo := mock.NewMockProductCatalog(ctrl), mock.NewMockIdentityRepo(ctrl)
			if tt.catalog != nil {
				products.EXPECT().ProductByKey(gomock.Any(), pk).Return(*tt.catalog, tt.catalogErr)
			}
			if tt.read {
				var rec biz.IdentityRecord
				if tt.rec != nil {
					rec = *tt.rec
				}
				repo.EXPECT().GetIdentity(gomock.Any(), testTenant, testProduct, dn).
					Return(rec, tt.rec != nil, tt.repoErr)
			}
			var calls []string
			uc := biz.NewInternalIdentityUsecase(biz.InternalIdentityDeps{
				Tx: directTx{mu: new(sync.Mutex), calls: &calls}, Products: products, Scope: fakeScope{err: tt.scopeErr},
				Repo: repo,
			})
			got, err := uc.Resolve(context.Background(), biz.IdentityInput{
				TenantID: testTenant, ProductKey: pk, DeviceName: dn, Scope: tt.scope,
			})
			if tt.read {
				assert.Equal(t, []string{"ro"}, calls, "内部池的只读事务")
			}
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
			case tt.wantReason != "":
				require.Error(t, err)
				assert.Equal(t, tt.wantReason, reasonOf(err))
				if tt.wantField != "" {
					assert.Contains(t, fieldOf(t, err), tt.wantField)
				} else {
					var xe *errorx.Error
					require.ErrorAs(t, err, &xe)
					assert.Equal(t, map[string]string{"product_key": pk, "device_name": dn}, xe.Metadata(),
						"各种不存在的情形返回相同的错误")
				}
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

// ptr 返回 v 的指针。
func ptr[T any](v T) *T { return &v }
