package data

import (
	"context"
	"fmt"
	"uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// DeviceDirectory 使用服务身份解析给定租户的数据范围。
type DeviceDirectory struct {
	Client devicev1.InternalServiceClient
}

// Visible 每批最多 1000 台，同一请求中没有返回的设备一律不可见。
func (d DeviceDirectory) Visible(ctx context.Context, tid uuid.UUID, scope biz.ScopeSnapshot,
	devices []uuid.UUID,
) ([]uuid.UUID, error) {
	if len(devices) == 0 || scope.Scope == principal.ScopeUnspecified {
		return nil, nil
	}
	ids := make([]string, len(devices))
	for i, id := range devices {
		ids[i] = id.String()
	}
	req := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: tid.String(), PageSize: 1000,
		Scope: &devicev1.TargetScope{
			DataScope: iamv1.DataScope(scope.Scope), Creator: scope.Creator,
			DepartmentIds: scope.Departments(),
		},
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: ids}},
	}
	response, err := d.Client.ResolveDeviceTargets(principal.WithToken(ctx, ""), req)
	if err != nil {
		return nil, fmt.Errorf("push: 解析设备集合: %w", err)
	}
	if response.GetNextPageToken() != "" {
		return nil, biz.ErrUnavailable
	}
	out := make([]uuid.UUID, 0, len(response.GetTargets()))
	for _, target := range response.GetTargets() {
		id, err := uuid.Parse(target.GetDeviceId())
		if err != nil {
			return nil, fmt.Errorf("push: 非法设备标识: %w", err)
		}
		out = append(out, id)
	}
	return out, nil
}
