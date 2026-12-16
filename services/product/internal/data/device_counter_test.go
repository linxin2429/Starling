package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

type countClient struct {
	devicev1.InternalServiceClient
	resp *devicev1.CountProductDevicesResponse
	err  error
}

func (c countClient) CountProductDevices(_ context.Context, _ *devicev1.CountProductDevicesRequest,
	_ ...grpc.CallOption,
) (*devicev1.CountProductDevicesResponse, error) {
	return c.resp, c.err
}

func TestDeviceCounter(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		resp *devicev1.CountProductDevicesResponse
		err  error
		want int64
		fail bool
	}{
		{name: "有设备", resp: &devicev1.CountProductDevicesResponse{DeviceCount: 4}, want: 4},
		{name: "无设备", resp: &devicev1.CountProductDevicesResponse{}},
		{name: "缺少响应", fail: true},
		{name: "负数", resp: &devicev1.CountProductDevicesResponse{DeviceCount: -1}, fail: true},
		{name: "计数失败", err: errors.New("device unavailable"), fail: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := NewDeviceCounter(countClient{resp: tt.resp, err: tt.err}, time.Second)
			n, err := c.CountProductDevices(principal.WithToken(t.Context(), "user"), idgen.New(), idgen.New())
			if tt.fail {
				require.Error(t, err)
				assert.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, n)
		})
	}
}
