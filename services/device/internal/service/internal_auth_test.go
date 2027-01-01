package service

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// internalSvcEnv 是 InternalService 三个 T6 方法的测试环境：真实用例 + mock 仓储，令牌 Codec 为 1000 / 1000。
type internalSvcEnv struct {
	products *mock.MockProductCatalog
	auth     *mock.MockAuthContextRepo
	identity *mock.MockIdentityRepo
	targets  *mock.MockTargetRepo
	groups   *mock.MockTargetGroupReader
	refs     *mock.MockFilterRefRepo
	secrets  *mock.MockDeviceSecrets
	svc      *InternalService
}

// nopAuthMetrics 丢弃认证上下文的指标。
type nopAuthMetrics struct{}

func (nopAuthMetrics) AuthContextLookup(bool) {}

func newInternalSvcEnv(t *testing.T) *internalSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &internalSvcEnv{
		products: mock.NewMockProductCatalog(ctrl), auth: mock.NewMockAuthContextRepo(ctrl),
		identity: mock.NewMockIdentityRepo(ctrl), targets: mock.NewMockTargetRepo(ctrl),
		groups: mock.NewMockTargetGroupReader(ctrl), refs: mock.NewMockFilterRefRepo(ctrl),
		secrets: mock.NewMockDeviceSecrets(ctrl),
	}
	pager, err := pagination.NewPager(strings.Repeat("k", 32), "",
		pagination.WithPageSizeLimits(biz.MaxTargetsPageSize, biz.MaxTargetsPageSize))
	require.NoError(t, err)
	e.svc = NewInternalService(nil,
		biz.NewInternalAuthUsecase(biz.InternalAuthDeps{
			Tx: directTx{}, Products: e.products, Repo: e.auth, Secrets: e.secrets, Metrics: nopAuthMetrics{},
		}),
		biz.NewInternalTargetsUsecase(biz.InternalTargetsDeps{
			QueryTx: directTx{}, Scope: passScope{}, QueryLimiter: noLimit{}, Targets: e.targets, Groups: e.groups,
			FilterRefs: e.refs, Metrics: nopMetrics{},
		}),
		biz.NewInternalIdentityUsecase(biz.InternalIdentityDeps{
			Tx: directTx{}, Products: e.products, Scope: passScope{}, Repo: e.identity,
		}),
		pager.Codec(), RuleDeps{}, nil)
	return e
}

// convProduct 是测试租户下的产品。
var convProduct = biz.Product{TenantID: convTenant, ID: convOrg, ProductKey: "a1B2c3D4e5F"}

func TestResolveDeviceAuthContext(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	sealed := biz.SealedSecret{Cipher: []byte("c"), KeyVersion: 1}
	e.products.EXPECT().ProductByKey(gomock.Any(), "a1B2c3D4e5F").Return(convProduct, nil).Times(2)
	e.auth.EXPECT().GetAuthRecord(gomock.Any(), convTenant, convOrg, "dev-0001").Return(biz.AuthRecord{
		DeviceID: convID, ProductID: convOrg, Enabled: false, Revision: 4, CredentialRevision: 2, Sealed: sealed,
	}, true, nil)
	e.secrets.EXPECT().Open(gomock.Any(), convTenant, convID, sealed).Return("Abc123", nil)
	resp, err := e.svc.ResolveDeviceAuthContext(context.Background(), &devicev1.ResolveDeviceAuthContextRequest{
		ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001",
	})
	require.NoError(t, err)
	assert.Equal(t, &devicev1.DeviceAuthContext{
		TenantId: convTenant.String(), ProductId: convOrg.String(), DeviceId: convID.String(), DeviceSecret: "Abc123",
		Disabled: true, Revision: 4, CredentialRevision: 2,
	}, resp)

	e.auth.EXPECT().GetAuthRecord(gomock.Any(), convTenant, convOrg, "dev-0002").Return(biz.AuthRecord{}, false, nil)
	_, err = e.svc.ResolveDeviceAuthContext(context.Background(), &devicev1.ResolveDeviceAuthContextRequest{
		ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0002",
	})
	assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err))
}
