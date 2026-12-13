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
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// fakeAuthMetrics 记录认证上下文的查询结果。
type fakeAuthMetrics struct{ found, notFound int }

func (m *fakeAuthMetrics) AuthContextLookup(found bool) {
	if found {
		m.found++
	} else {
		m.notFound++
	}
}

var (
	testDeviceID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")
	testSealedS  = biz.SealedSecret{Cipher: []byte("c"), KeyVersion: 2}
)

func TestInternalAuthResolve(t *testing.T) {
	t.Parallel()
	const pk, dn = "a1B2c3D4e5F", "dev-0001"
	rec := biz.AuthRecord{
		DeviceID: testDeviceID, ProductID: testProduct, Enabled: true, Revision: 7, CredentialRevision: 2,
		Sealed: testSealedS,
	}
	tests := []struct {
		name string
		// productErr 为产品目录返回的错误；repo 为 nil 时不应读库。
		productErr error
		repo       func(r *mock.MockAuthContextRepo)
		openErr    error
		opened     bool
		want       *biz.AuthContext
		wantReason string
		wantErr    error
		found      int
		notFound   int
		txCalls    []string
	}{
		{
			name: "found",
			repo: func(r *mock.MockAuthContextRepo) {
				r.EXPECT().GetAuthRecord(gomock.Any(), testTenant, testProduct, dn).Return(rec, true, nil)
			},
			opened: true,
			want: &biz.AuthContext{
				TenantID: testTenant, ProductID: testProduct, DeviceID: testDeviceID, Secret: "s3cret", Revision: 7,
				CredentialRevision: 2,
			},
			found: 1, txCalls: []string{"ro"},
		},
		{
			name: "disabled",
			repo: func(r *mock.MockAuthContextRepo) {
				disabled := rec
				disabled.Enabled = false
				r.EXPECT().GetAuthRecord(gomock.Any(), testTenant, testProduct, dn).Return(disabled, true, nil)
			},
			opened: true,
			want: &biz.AuthContext{
				TenantID: testTenant, ProductID: testProduct, DeviceID: testDeviceID, Secret: "s3cret", Disabled: true,
				Revision: 7, CredentialRevision: 2,
			},
			found: 1, txCalls: []string{"ro"},
		},
		{
			name: "product_not_found", productErr: biz.ErrProductNotInCatalog, wantReason: "DEVICE_NOT_FOUND",
			notFound: 1,
		},
		{
			name: "product_unavailable", productErr: errBoom, wantErr: errBoom,
		},
		{
			name: "device_not_found",
			repo: func(r *mock.MockAuthContextRepo) {
				r.EXPECT().GetAuthRecord(gomock.Any(), testTenant, testProduct, dn).Return(biz.AuthRecord{}, false, nil)
			},
			wantReason: "DEVICE_NOT_FOUND", notFound: 1, txCalls: []string{"ro"},
		},
		{
			name: "repo_error",
			repo: func(r *mock.MockAuthContextRepo) {
				r.EXPECT().GetAuthRecord(gomock.Any(), testTenant, testProduct, dn).Return(biz.AuthRecord{}, false, errBoom)
			},
			wantErr: errBoom, txCalls: []string{"ro"},
		},
		{
			name: "decrypt_failed",
			repo: func(r *mock.MockAuthContextRepo) {
				r.EXPECT().GetAuthRecord(gomock.Any(), testTenant, testProduct, dn).Return(rec, true, nil)
			},
			opened: true, openErr: errBoom, wantReason: errorx.ReasonUnavailable, txCalls: []string{"ro"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			products, repo, secrets := mock.NewMockProductCatalog(ctrl), mock.NewMockAuthContextRepo(ctrl),
				mock.NewMockDeviceSecrets(ctrl)
			products.EXPECT().ProductByKey(gomock.Any(), pk).Return(product(biz.NodeTypeDirect), tt.productErr)
			if tt.repo != nil {
				tt.repo(repo)
			}
			if tt.opened {
				secrets.EXPECT().Open(gomock.Any(), testTenant, testDeviceID, testSealedS).Return("s3cret", tt.openErr)
			}
			var calls []string
			m := &fakeAuthMetrics{}
			uc := biz.NewInternalAuthUsecase(biz.InternalAuthDeps{
				Tx: directTx{mu: new(sync.Mutex), calls: &calls}, Products: products, Repo: repo, Secrets: secrets,
				Metrics: m,
			})
			got, err := uc.Resolve(context.Background(), pk, dn)
			assert.Equal(t, tt.txCalls, calls, "内部池的只读事务")
			assert.Equal(t, tt.found, m.found)
			assert.Equal(t, tt.notFound, m.notFound)
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
			case tt.wantReason != "":
				require.Error(t, err)
				assert.Equal(t, tt.wantReason, reasonOf(err))
				assert.NotContains(t, err.Error(), "s3cret", "错误不含密钥")
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestDeviceByNameNotFound(t *testing.T) {
	t.Parallel()
	var e *errorx.Error
	require.ErrorAs(t, biz.DeviceByNameNotFound("a1B2c3D4e5F", "dev-0001"), &e)
	assert.Equal(t, "DEVICE_NOT_FOUND", e.Reason())
	assert.Equal(t, map[string]string{"product_key": "a1B2c3D4e5F", "device_name": "dev-0001"}, e.Metadata())
}
