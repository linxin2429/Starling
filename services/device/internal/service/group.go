package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// DeviceGroupService 实现 iot.device.v1.DeviceGroupService：只做 proto 与领域对象的转换、掩码、过滤与分页令牌、DSL 错误映射，
// 业务规则在 biz。租户只来自调用主体（第 14 节）；分组租户内共享，成员的可见性按设备的数据范围判定。
type DeviceGroupService struct {
	devicev1.UnimplementedDeviceGroupServiceServer

	uc    *biz.GroupUsecase
	pager *pagination.Pager
}

// NewDeviceGroupService 创建分组服务；pager 的签名密钥用于列表的 offset 令牌。
func NewDeviceGroupService(uc *biz.GroupUsecase, pager *pagination.Pager) *DeviceGroupService {
	return &DeviceGroupService{uc: uc, pager: pager}
}

// groupTarget 返回调用方租户与资源名中的分组 ID。
func groupTarget(ctx context.Context, name string) (uuid.UUID, uuid.UUID, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := groupParseName(name)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return caller.TenantID, id, nil
}

// GetDeviceGroup 实现 DeviceGroupService。
func (s *DeviceGroupService) GetDeviceGroup(ctx context.Context, req *devicev1.GetDeviceGroupRequest,
) (*devicev1.DeviceGroup, error) {
	tenantID, id, err := groupTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	g, err := s.uc.Get(ctx, tenantID, id)
	if err != nil {
		return nil, err
	}
	return groupToProto(g), nil
}

// ListDeviceGroups 实现 DeviceGroupService：AND 子集过滤（display_name、type、device）、排序与 offset 分页；令牌绑定租户、
// 过滤与排序。device 对调用方不可见时结果为空。
func (s *DeviceGroupService) ListDeviceGroups(ctx context.Context, req *devicev1.ListDeviceGroupsRequest,
) (*devicev1.ListDeviceGroupsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, biz.DeviceGroupCollection, caller.TenantID.String(), req.GetFilter(), req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	q, err := groupQueryFromProto(req.GetFilter(), req.GetOrderBy(), page.Listing())
	if err != nil {
		return nil, err
	}
	list, err := s.uc.List(ctx, caller.TenantID, q)
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, list.Groups)
	if err != nil {
		return nil, err
	}
	resp := &devicev1.ListDeviceGroupsResponse{
		DeviceGroups: make([]*devicev1.DeviceGroup, 0, len(rows)), NextPageToken: next,
		TotalSize: clampInt32(list.Total),
	}
	for _, g := range rows {
		resp.DeviceGroups = append(resp.DeviceGroups, groupToProto(g))
	}
	return resp, nil
}

// CreateDeviceGroup 实现 DeviceGroupService；request_id 只接受不去重。
func (s *DeviceGroupService) CreateDeviceGroup(ctx context.Context, req *devicev1.CreateDeviceGroupRequest,
) (*devicev1.DeviceGroup, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	pb := req.GetDeviceGroup()
	g, err := s.uc.Create(ctx, biz.CreateGroupInput{
		TenantID: caller.TenantID, Type: biz.GroupType(pb.GetType()), GroupSettings: groupSettingsFromProto(pb),
	})
	if err != nil {
		return nil, filterError(err)
	}
	return groupToProto(g), nil
}

// UpdateDeviceGroup 实现 DeviceGroupService（掩码只允许 display_name、description、filter；"*" 全量替换三者）。
func (s *DeviceGroupService) UpdateDeviceGroup(ctx context.Context, req *devicev1.UpdateDeviceGroupRequest,
) (*devicev1.DeviceGroup, error) {
	pb := req.GetDeviceGroup()
	tenantID, id, err := groupTarget(ctx, pb.GetName())
	if err != nil {
		return nil, err
	}
	fields, err := groupUpdateFields(req)
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, pb.GetEtag())
	if err != nil {
		return nil, err
	}
	g, err := s.uc.Update(ctx, biz.UpdateGroupInput{
		TenantID: tenantID, ID: id, ExpectedRevision: rev, Fields: fields, Values: groupSettingsFromProto(pb),
	})
	if err != nil {
		return nil, filterError(err)
	}
	return groupToProto(g), nil
}

// DeleteDeviceGroup 实现 DeviceGroupService。
func (s *DeviceGroupService) DeleteDeviceGroup(ctx context.Context, req *devicev1.DeleteDeviceGroupRequest,
) (*emptypb.Empty, error) {
	tenantID, id, err := groupTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, tenantID, id, rev); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// AddDeviceGroupDevices 实现 DeviceGroupService。
func (s *DeviceGroupService) AddDeviceGroupDevices(ctx context.Context, req *devicev1.AddDeviceGroupDevicesRequest,
) (*devicev1.AddDeviceGroupDevicesResponse, error) {
	out, err := s.changeMembers(ctx, req.GetName(), req.GetDevices(), s.uc.AddDevices)
	if err != nil {
		return nil, err
	}
	return &devicev1.AddDeviceGroupDevicesResponse{
		AddedCount: clampInt32(int64(out.Changed)), MemberCount: clampInt32(out.MemberCount),
	}, nil
}

// RemoveDeviceGroupDevices 实现 DeviceGroupService。
func (s *DeviceGroupService) RemoveDeviceGroupDevices(ctx context.Context,
	req *devicev1.RemoveDeviceGroupDevicesRequest,
) (*devicev1.RemoveDeviceGroupDevicesResponse, error) {
	out, err := s.changeMembers(ctx, req.GetName(), req.GetDevices(), s.uc.RemoveDevices)
	if err != nil {
		return nil, err
	}
	return &devicev1.RemoveDeviceGroupDevicesResponse{
		RemovedCount: clampInt32(int64(out.Changed)), MemberCount: clampInt32(out.MemberCount),
	}, nil
}

// changeMembers 解析分组与设备资源名后执行成员增删。
func (s *DeviceGroupService) changeMembers(ctx context.Context, name string, devices []string,
	fn func(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID) (*biz.GroupMembership, error),
) (*biz.GroupMembership, error) {
	tenantID, id, err := groupTarget(ctx, name)
	if err != nil {
		return nil, err
	}
	ids, err := groupDeviceIDs(devices)
	if err != nil {
		return nil, err
	}
	return fn(ctx, tenantID, id, ids)
}
