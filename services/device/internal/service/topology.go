package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ListSubDevices 按网关、租户绑定签名游标，每页重新检查对象可见性。
func (s *DeviceService) ListSubDevices(ctx context.Context, req *devicev1.ListSubDevicesRequest,
) (*devicev1.ListSubDevicesResponse, error) {
	tenant, gateway, err := target(ctx, req.GetParent())
	if err != nil {
		return nil, err
	}
	size := req.GetPageSize()
	if size == 0 {
		size = 50
	}
	codec := s.pager.Codec()
	hash := pagination.FilterHash("ListSubDevices", tenant.String(), gateway.String())
	pos, err := codec.Resolve(pagination.Request{PageSize: size, PageToken: req.GetPageToken()}, hash)
	if err != nil {
		return nil, err
	}
	var after uuid.UUID
	if len(pos.Keyset) > 0 {
		if after, err = uuid.Parse(pos.Keyset[0]); err != nil {
			return nil, biz.InvalidField("page_token", "设备游标无效")
		}
	}
	list, err := s.uc.ListSubDevices(ctx, tenant, gateway, after, pos.FetchSize())
	if err != nil {
		return nil, err
	}
	rows := pagination.Trim(pos, list.Devices)
	resp := &devicev1.ListSubDevicesResponse{TotalSize: clampInt32(list.Total), SubDevices: topologyDevices(rows)}
	if pos.HasMore(len(list.Devices)) {
		resp.NextPageToken, err = codec.NextKeyset(true, []string{rows[len(rows)-1].ID.String()}, hash)
		if err != nil {
			return nil, err
		}
	}
	return resp, nil
}

func topologyDevices(rows []*biz.Device) []*devicev1.Device {
	out := make([]*devicev1.Device, len(rows))
	for i, d := range rows {
		out[i] = deviceToProto(d)
	}
	return out
}

func (s *DeviceService) changeTopology(ctx context.Context, name string, members []string,
	attach bool,
) ([]*biz.Device, error) {
	tenant, gateway, err := target(ctx, name)
	if err != nil {
		return nil, err
	}
	ids, err := groupDeviceIDs(members)
	if err != nil {
		return nil, err
	}
	return s.uc.ChangeTopology(ctx, biz.TopologyChange{Tenant: tenant, Gateway: gateway, Members: ids, Attach: attach})
}

// AttachSubDevices 整批挂载并按请求顺序返回成员。
func (s *DeviceService) AttachSubDevices(ctx context.Context, req *devicev1.AttachSubDevicesRequest,
) (*devicev1.AttachSubDevicesResponse, error) {
	rows, err := s.changeTopology(ctx, req.GetName(), req.GetSubDevices(), true)
	if err != nil {
		return nil, err
	}
	return &devicev1.AttachSubDevicesResponse{SubDevices: topologyDevices(rows)}, nil
}

// DetachSubDevices 解除当前网关与指定成员的归属。
func (s *DeviceService) DetachSubDevices(ctx context.Context, req *devicev1.DetachSubDevicesRequest,
) (*emptypb.Empty, error) {
	if _, err := s.changeTopology(ctx, req.GetName(), req.GetSubDevices(), false); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}
