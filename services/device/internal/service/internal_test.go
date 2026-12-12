package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

func TestInternalCountProductDevices(t *testing.T) {
	t.Parallel()
	counter := mock.NewMockProductDeviceCounter(gomock.NewController(t))
	svc := NewInternalService(biz.NewInternalCountUsecase(biz.InternalCountDeps{Tx: directTx{}, Counter: counter}))
	counter.EXPECT().CountProductDevices(gomock.Any(), convTenant, convID).Return(int64(5), nil)
	resp, err := svc.CountProductDevices(context.Background(), &devicev1.CountProductDevicesRequest{
		TenantId: convTenant.String(), ProductId: convID.String(),
	})
	require.NoError(t, err)
	assert.Equal(t, int64(5), resp.GetDeviceCount())
	for _, req := range []*devicev1.CountProductDevicesRequest{
		{TenantId: "x", ProductId: convID.String()}, {TenantId: convTenant.String(), ProductId: "y"},
	} {
		_, err := svc.CountProductDevices(context.Background(), req)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	}
	counter.EXPECT().CountProductDevices(gomock.Any(), convTenant, convID).
		Return(int64(0), errorx.Unavailable(errorx.ReasonUnavailable, "db"))
	_, err = svc.CountProductDevices(context.Background(), &devicev1.CountProductDevicesRequest{
		TenantId: convTenant.String(), ProductId: convID.String(),
	})
	assert.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
	_, err = svc.ResolveDeviceAuthContext(context.Background(), &devicev1.ResolveDeviceAuthContextRequest{})
	assert.Equal(t, codes.Unimplemented, status.Code(err), "其余方法由 T6 实现")
}
