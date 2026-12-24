package management

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

type targetSource struct {
	devicev1.InternalServiceClient
	productclient.Resolver
	t                         *testing.T
	tenant, device, product   uuid.UUID
	response                  *devicev1.ResolveDeviceTargetsResponse
	config                    *productv1.ProductConfig
	deviceErr, productErr     error
	deviceCalls, productCalls int
}

func newTargetSource(t *testing.T) *targetSource {
	t.Helper()
	s := &targetSource{t: t, tenant: idgen.New(), device: idgen.New(), product: idgen.New()}
	s.response = &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{{
		DeviceId: s.device.String(), ProductId: s.product.String(), DeviceName: "sensor-0001",
	}}}
	s.config = &productv1.ProductConfig{
		TenantId: s.tenant.String(), ProductId: s.product.String(),
		ProductKey: "product0001", Revision: 1,
	}
	return s
}

func (s *targetSource) ResolveDeviceTargets(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest,
	_ ...grpc.CallOption,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	s.deviceCalls++
	_, token := principal.Token(ctx)
	assert.False(s.t, token)
	md, _ := metadata.FromOutgoingContext(ctx)
	assert.Empty(s.t, md.Get(grpcx.HeaderPrincipal))
	assert.Equal(s.t, s.tenant.String(), req.GetTenantId())
	assert.Equal(s.t, []string{s.device.String()}, req.GetDeviceIds().GetDeviceIds())
	assert.Equal(s.t, iamv1.DataScope_DATA_SCOPE_ALL, req.GetScope().GetDataScope())
	return s.response, s.deviceErr
}

func (s *targetSource) ResolveProductConfig(ctx context.Context, key productclient.Key) (*productv1.ProductConfig, error) {
	s.productCalls++
	_, token := principal.Token(ctx)
	assert.False(s.t, token)
	assert.Equal(s.t, productclient.ByID(s.tenant, s.product), key)
	return s.config, s.productErr
}

func (s *targetSource) environment() (context.Context, Targets) {
	s.t.Helper()
	o := productclient.DefaultOptions()
	o.MaxEntries, o.MaxThingModels, o.MaxNegativeEntries = 1, 1, 1
	c, err := productclient.NewCache(s, o)
	require.NoError(s.t, err)
	p := &principal.Principal{TenantID: s.tenant.String(), Type: principal.TypeUser, DataScope: principal.ScopeAll}
	ctx := principal.WithToken(principal.WithPrincipal(s.t.Context(), p), "upstream")
	ctx = metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, "other-user")
	return ctx, Targets{Device: s, Products: c}
}

func TestResolveTargets(t *testing.T) {
	t.Parallel()
	s := newTargetSource(t)
	ctx, targets := s.environment()
	for range 2 {
		d, err := targets.Resolve(ctx, s.device)
		require.NoError(t, err)
		assert.Equal(t, s.product, d.ProductID)
		assert.Equal(t, s.device, d.DeviceID)
		assert.Equal(t, s.tenant, d.TenantID)
		assert.Equal(t, "product0001", d.ProductKey)
		assert.Equal(t, "sensor-0001", d.DeviceName)
	}
	assert.Equal(t, 2, s.deviceCalls, "即便产品已缓存，也必须重新核实设备对象权限")
	assert.Equal(t, 1, s.productCalls)
	_, ok := principal.Token(ctx)
	assert.True(t, ok, "服务间调用不能改变原调用者")
}

func TestTargetErrors(t *testing.T) {
	t.Parallel()
	limited := errorx.ResourceExhausted(errorx.ReasonRateLimited, "并发限制").WithMetadata("scope", "tenant")
	for _, tc := range []struct {
		name     string
		mutate   func(*targetSource)
		expected error
	}{
		{"不可见", func(s *targetSource) { s.response.Targets = nil }, admin.ErrDeviceSessionNotFound},
		{"设备限流", func(s *targetSource) { s.deviceErr = limited }, limited},
		{"设备超时", func(s *targetSource) { s.deviceErr = context.DeadlineExceeded }, admin.ErrUnavailable},
		{"设备不符", func(s *targetSource) { s.response.Targets[0].DeviceId = idgen.New().String() }, admin.ErrUnavailable},
		{"设备名非法", func(s *targetSource) { s.response.Targets[0].DeviceName = "bad.id" }, admin.ErrUnavailable},
		{"产品 ID 非法", func(s *targetSource) { s.response.Targets[0].ProductId = "bad" }, admin.ErrUnavailable},
		{"产品租户不符", func(s *targetSource) { s.config.TenantId = idgen.New().String() }, admin.ErrUnavailable},
		{"产品 ID 不符", func(s *targetSource) { s.config.ProductId = idgen.New().String() }, admin.ErrUnavailable},
		{"产品标识非法", func(s *targetSource) { s.config.ProductKey = "bad.pk" }, admin.ErrUnavailable},
		{"产品不可用", func(s *targetSource) { s.productErr = limited }, admin.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newTargetSource(t)
			tc.mutate(s)
			ctx, targets := s.environment()
			_, err := targets.Resolve(ctx, s.device)
			require.Equal(t, errorx.ReasonOf(tc.expected), errorx.ReasonOf(err))
			if errorx.IsReason(tc.expected, errorx.ReasonRateLimited) {
				assert.Same(t, limited, err)
			}
		})
	}
}

func TestCallerScope(t *testing.T) {
	t.Parallel()
	tenant, org := idgen.New(), idgen.New().String()
	for _, tc := range []struct {
		name  string
		typ   principal.Type
		scope principal.DataScope
		admin bool
		want  string
	}{
		{"应用创建者", principal.TypeApp, principal.ScopeSelf, false, "app:"},
		{"用户创建者", principal.TypeUser, principal.ScopeSelf, false, "user:"},
		{"自定义部门", principal.TypeUser, principal.ScopeCustom, false, org},
		{"部门及下级", principal.TypeApp, principal.ScopeOrgAndBelow, false, org},
		{"代租户", principal.TypeUser, principal.ScopeUnspecified, true, "all"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := &principal.Principal{
				TenantID: tenant.String(), ID: idgen.New().String(), Type: tc.typ, PlatformAdmin: tc.admin,
				DataScope: tc.scope, OrgIDs: []string{org},
			}
			tid, scope, err := callerScope(principal.WithPrincipal(t.Context(), p))
			require.NoError(t, err)
			assert.Equal(t, tenant, tid)
			if tc.admin {
				assert.Equal(t, iamv1.DataScope_DATA_SCOPE_ALL, scope.GetDataScope())
				return
			}
			assert.Equal(t, iamv1.DataScope(tc.scope), scope.GetDataScope())
			if tc.scope == principal.ScopeSelf {
				assert.Equal(t, tc.want+p.ID, scope.GetCreator())
				assert.Empty(t, scope.GetDepartmentIds())
			} else {
				assert.Equal(t, []string{org}, scope.GetDepartmentIds())
				assert.Empty(t, scope.GetCreator())
			}
		})
	}
	for _, p := range []*principal.Principal{
		nil,
		{Type: principal.TypeUser},
		{Type: principal.TypeApp, TenantID: "bad"},
		{Type: principal.TypeUser, TenantID: tenant.String(), DataScope: principal.ScopeUnspecified},
		{Type: principal.TypeService, TenantID: tenant.String(), DataScope: principal.ScopeAll},
		{Type: principal.TypeDevice, TenantID: tenant.String()},
	} {
		_, err := (Targets{}).Resolve(principal.WithPrincipal(t.Context(), p), idgen.New())
		require.Error(t, err)
	}
}
