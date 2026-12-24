package client

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// DeviceResolver 是设备可见性查询所需的内部 RPC。
type DeviceResolver interface {
	ResolveDeviceTargets(context.Context, *devicev1.ResolveDeviceTargetsRequest, ...grpc.CallOption) (
		*devicev1.ResolveDeviceTargetsResponse, error)
}

// Devices 经 data 服务身份发送数据范围快照。输入列表最多 1000 项，一个请求即可读完。
type Devices struct{ RPC DeviceResolver }

// Lookup 在每批请求发出时重新检查设备归属与可见性，保留设备服务的限流和不可用错误。
func (d Devices) Lookup(ctx context.Context, actor query.Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = id.String()
	}
	resp, err := d.RPC.ResolveDeviceTargets(principal.WithToken(ctx, ""), &devicev1.ResolveDeviceTargetsRequest{
		TenantId: actor.TenantID.String(), PageSize: 1000,
		Scope: &devicev1.TargetScope{
			DataScope:     iamv1.DataScope(actor.Scope.DataScope),
			DepartmentIds: actor.Scope.DepartmentIDs, Creator: actor.Scope.Creator,
		},
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: names}},
	})
	if err != nil {
		return nil, fmt.Errorf("device: 解析可见设备: %w", err)
	}
	if resp == nil || resp.NextPageToken != "" {
		return nil, biz.ErrUnavailable
	}
	out := make(map[uuid.UUID]uuid.UUID, len(resp.Targets))
	for _, target := range resp.Targets {
		device, e1 := idgen.Parse(target.GetDeviceId())
		product, e2 := idgen.Parse(target.GetProductId())
		if e1 != nil || e2 != nil || product == uuid.Nil || device == uuid.Nil {
			return nil, biz.ErrUnavailable
		}
		out[device] = product
	}
	return out, nil
}
