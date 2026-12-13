package service

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func TestResolveDeviceIdentity(t *testing.T) {
	t.Parallel()
	const creator = "user:0193a1b2-0000-7000-8000-000000000101"
	newReq := func() *devicev1.ResolveDeviceIdentityRequest {
		return &devicev1.ResolveDeviceIdentityRequest{
			TenantId: convTenant.String(), ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001",
			Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Creator: creator},
		}
	}
	e := newInternalSvcEnv(t)
	e.products.EXPECT().ProductByKey(gomock.Any(), "a1B2c3D4e5F").Return(convProduct, nil)
	e.identity.EXPECT().GetIdentity(gomock.Any(), convTenant, convOrg, "dev-0001").Return(biz.IdentityRecord{
		DeviceID: convID, ProductID: convOrg, Enabled: false, Owner: biz.Owner{TenantID: convTenant, CreatedBy: creator},
	}, true, nil)
	resp, err := e.svc.ResolveDeviceIdentity(context.Background(), newReq())
	require.NoError(t, err)
	assert.Equal(t, &devicev1.ResolveDeviceIdentityResponse{
		ProductId: convOrg.String(), DeviceId: convID.String(), Disabled: true,
	}, resp, "快照的本人范围按发起者匹配")

	for name, mutate := range map[string]func(r *devicev1.ResolveDeviceIdentityRequest){
		"bad_tenant":           func(r *devicev1.ResolveDeviceIdentityRequest) { r.TenantId = "x" },
		"self_without_creator": func(r *devicev1.ResolveDeviceIdentityRequest) { r.Scope.Creator = "" },
		"bad_department":       func(r *devicev1.ResolveDeviceIdentityRequest) { r.Scope.DepartmentIds = []string{"x"} },
	} {
		req := newReq()
		mutate(req)
		_, err := e.svc.ResolveDeviceIdentity(context.Background(), req)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), name)
	}

	// 大写的部门 ID 规范化后与设备的所属部门匹配（与设备集合解析的判定一致）
	e.products.EXPECT().ProductByKey(gomock.Any(), "a1B2c3D4e5F").Return(convProduct, nil)
	e.identity.EXPECT().GetIdentity(gomock.Any(), convTenant, convOrg, "dev-0001").Return(biz.IdentityRecord{
		DeviceID: convID, ProductID: convOrg, Enabled: true,
		Owner: biz.Owner{TenantID: convTenant, OrgID: convOrg, CreatedBy: creator},
	}, true, nil)
	req := newReq()
	req.Scope = &devicev1.TargetScope{
		DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT, DepartmentIds: []string{strings.ToUpper(convOrg.String())},
	}
	resp, err = e.svc.ResolveDeviceIdentity(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, convID.String(), resp.GetDeviceId())
}
